import os
import logging
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import yaml
import mlflow
from mlflow.models import infer_signature
import boto3
from kafka import KafkaConsumer
import json
from sklearn.model_selection import RandomizedSearchCV, train_test_split, StratifiedKFold
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OneHotEncoder, OrdinalEncoder, StandardScaler
from sklearn.metrics import make_scorer, fbeta_score, precision_recall_curve, average_precision_score, precision_score, recall_score, f1_score, confusion_matrix
from xgboost import XGBClassifier
from imblearn.pipeline import Pipeline as ImbPipeline
from imblearn.over_sampling import SMOTE

from dotenv import load_dotenv
from sklearn.metrics import confusion_matrix

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("./fraud_detection_model.log"),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

class FraudDetectionTraining:
    def __init__(self, config_path='/app/config.yaml'):
        os.environ['GIT_PYTHON_REFRESH'] = 'quiet'  # Suppress GitPython warnings
        os.environ['GIT_PYTHON_GIT_EXECUTABLE'] = '/usr/bin/git'  # Ensure GitPython uses the correct git executable

        # Load configuration
        load_dotenv(dotenv_path='/app/.env')

        self.config = self._load_config(config_path)

        os.environ.update({
            'AWS_ACCESS_KEY_ID': os.getenv('AWS_ACCESS_KEY_ID'),
            'AWS_SECRET_ACCESS_KEY': os.getenv('AWS_SECRET_ACCESS_KEY'),
            'AWS_S3_ENDPOINT_URL': self.config['mlflow']['s3_endpoint_url']
        })

        self._validate_environment()

        mlflow.set_tracking_uri(self.config['mlflow']['tracking_uri'])
        mlflow.set_experiment(self.config['mlflow']['experiment_name'])

    def _load_config(self, config_path: str) -> dict:
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            logger.info(f"Configuration loaded successfully from {config_path}")
            return config
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            raise

    def _validate_environment(self):
        required_vars = ['KAFKA_BOOTSTRAP_SERVERS', 'KAFKA_USERNAME', 'KAFKA_PASSWORD']

        missing_vars = [var for var in required_vars if not os.getenv(var)]

        if missing_vars:
            raise ValueError(f"Missing required environment variables: {missing_vars}")
        
        self._check_minio_connection()

    def _check_minio_connection(self):
        try:
            s3 = boto3.client(
                's3',
                endpoint_url=self.config['mlflow']['s3_endpoint_url'],
                aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
                aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
            )

            buckets = s3.list_buckets()
            bucket_names = [b['Name'] for b in buckets.get('Buckets', [])]
            logger.info(f"Successfully connected to MinIO. Available buckets: {bucket_names}")


            mlflow_bucket = self.config['mlflow'].get('bucket', 'mlflow')

            if mlflow_bucket not in bucket_names:
                s3.create_bucket(Bucket=mlflow_bucket)
                logger.info(f"Created bucket '{mlflow_bucket}' for MLflow artifacts.")

        except Exception as e:
            logger.error(f"Failed to connect to MinIO: {e}")
            raise

    def read_data_from_kafka(self) -> pd.DataFrame:
        try:
            topic = self.config['kafka']['topic']
            logger.info(f"connecting to kafka topic {topic}" )

            consumer = KafkaConsumer(
                topic,
                bootstrap_servers = [self.config['kafka']['bootstrap_servers']],
                security_protocol = 'SASL_PLAINTEXT',
                sasl_mechanism = 'PLAIN',
                sasl_plain_username = self.config['kafka']['username'],
                sasl_plain_password = self.config['kafka']['password'],
                value_deserializer = lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset = 'earliest',
                consumer_timeout_ms = self.config['kafka'].get('consumer_timeout_ms', 10000)
            )

            message = [msg.value for msg in consumer]
            consumer.close()

            df = pd.DataFrame(message)
            if df.empty:
                raise ValueError(f"No messages found in Kafka topic '{topic}'")
            
            df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)

            if 'is_fraud' not in df.columns:
                raise ValueError("Missing fraud label ('is_fraud') in kafka data")

            #calculate and log the fraud rate (percentage of fraudulent transactions)
            fraud_rate = df['is_fraud'].mean() * 100
            logger.info(f"Kafka data read successfully with {len(df)} records. Fraud rate: {fraud_rate:.2f}%")

            return df

        except Exception as e:
            logger.error(f"Error occurred while reading data from Kafka: {e}")
            raise
    
    def create_features(self, df: pd.DataFrame) -> pd.DataFrame:

        df = df.sort_values(['user_id', 'timestamp']).copy()

        # ---- Temporal features ----
        df['transaction_hour'] = df['timestamp'].dt.hour

        #flag trxns during night hourse (between 11PM and 5 AM)
        df['is_night'] = ((df['transaction_hour'] >= 23) | (df['transaction_hour'] <= 5)).astype(int)

        #flag transactions happening on weekends (Saturdays=5 and Sundays=6)
        df['is_weekend'] = (df['timestamp'].dt.dayofweek >= 5).astype(int)
        
        #txn day
        df['transaction_day'] = df['timestamp'].dt.day

        # ---- User behavior features ----
        # Calculate rolling features for each user
        df['user_activity_24h'] = df.groupby('user_id', group_keys=False).apply(
            lambda x: x['amount'].rolling('24h', on='timestamp', closed='left').count().fillna(0)
        )

        # --- Amount-based features ---
        # Ratio of current transaction amount to the average transaction amount for that user
        df['amount_to_avg_ration'] = df.groupby('user_id', group_keys=False).apply(
            lambda x: x['amount'] / (x['amount'].rolling(7, min_periods=1).mean()).fillna(1.0)
        )

        # --- Merchant-based features ---
        # Flag if it is a high_risk merchant
        high_risk_merchants = self.config['features'].get('high_risk_merchants', ['QuickCash', 'FastLoans', 'MoneyExpress'])
        df['merchant_risk'] = df['merchant'].isin(high_risk_merchants).astype(int)

        feature_cols = [
            'amount', 'is_night', 'is_weekend', 'user_activity_24h', 'amount_to_avg_ration', 'merchant_risk', 'merchant'
        ]

        if 'is_fraud' not in df.columns:
            raise ValueError("Missing target variable 'is_fraud' in the data")
        
        return df[feature_cols + ['is_fraud']]


    def train_model(self):
        try:
            logger.info("Starting model training process...")

            #read raw transaction data from kafka
            df = self.read_data_from_kafka()

            #start feature engineering from the raw data
            data = self.create_features(df)

            #split data into features and target
            X = data.drop(columns=['is_fraud'])
            y = data['is_fraud']

            if y.sum() == 0:
                raise ValueError("No positive samples found in the training data. Cannot train model.")
            
            if y.sum() < 10:
                logger.warning(f"Low positive sample count ({y.sum()}). Consider additional data augmentation.")

            X_train, X_test, y_train, y_test = train_test_split(
                X, y, 
                test_size=self.config['model'].get('test_size', 0.2), 
                random_state=self.config['model'].get('seed', 42), 
                stratify=y
                )
            
            with mlflow.start_run():
                mlflow.log_metrics({
                    'train_samples': X_train.shape[0],
                    'positive_samples': int(y_train.sum()),
                    'class_ratio': float(y_train.mean()),
                    'test_samples': X_test.shape[0]
                })

                preprocessor = ColumnTransformer([
                        ('merchant_encoder', OrdinalEncoder(
                            handle_unknown ='use_encoded_value', unknown_value=-1, dtype=np.float32
                        ), ['merchant'])
                    ], remainder='passthrough'
                )

                xgb = XGBClassifier(
                    eval_metric='aucpr',
                    random_state=self.config['model'].get('seed', 42),
                    reg_lambda=self.config['model']['params'].get('reg_lambda', 1.0),
                    n_estimators=self.config['model']['params']['n_estimators'],
                    n_jobs=-1,
                    tree_method=self.config['model']['params'].get('tree_method', 'hist'),

                )

                # ----- pipeline construction-----
                #preprocessing
                #class imbaalance handling with SMOTE
                #prediction with xgboost classifier
                pipeline = ImbPipeline([
                    ('preprocessor', preprocessor),
                    ('smote', SMOTE(random_state=self.config['model'].get('seed', 42))),
                    ('classifier', xgb)
                ], memory='/.cache')

                params_dist = {
                    'classifier__max_depth': [3, 5, 7],
                    'classifier__learning_rate': [0.01, 0.05, 0.1],
                    'classifier__subsample': [0.6, 0.8, 1.0],
                    'classifier__colsample_bytree': [0.6, 0.8, 1.0],
                    'classifier__gamma': [0, 0.1, 0.3],
                    'classifier__reg_alpha': [0, 0.1, 0.5]
                }

                searcher = RandomizedSearchCV(
                    pipeline,
                    params_dist,
                    n_iter=20,
                    scoring=make_scorer(fbeta_score, beta=2, zero_division=0),
                    cv=StratifiedKFold(n_splits=3, shuffle=True),
                    n_jobs=-1,
                    refit=True,
                    error_score='raise',
                    random_state=self.config['model'].get('seed', 42)

                )

                logger.info("Starting hyperparameter tuning with RandomizedSearchCV...")
                searcher.fit(X_train, y_train)
                best_model = searcher.best_estimator_ #get the best model from the searcher
                best_params = searcher.best_params_ #get the best hyperparameters found during the search
                logger.info(f"Best hyperparameters found: {best_params}")

                train_proba = best_model.predict_proba(X_train)[:, 1]
                precision_arr, recall_arr, thresholds_arr = precision_recall_curve(y_train, train_proba)

                f1_scores = [2 * (p * r) / (p + r) if (p + r) > 0 else 0 for p, r in zip(precision_arr[:-1], recall_arr[:-1])]
                best_threshold = thresholds_arr[np.argmax(f1_scores)]
                logger.info(f"Optimal threshold for F2-score: {best_threshold:.4f}")

                X_test_processed = best_model.named_steps['preprocessor'].transform(X_test)

                test_proba = best_model.named_steps['classified'].predict_proba(X_test_processed)[:,1]

                y_pred = (test_proba >= best_threshold).astype(int)

                metrics = {
                    'auc_pr': float(average_precision_score(y_test, test_proba)),
                    'precision': float(precision_score(y_test, y_pred, zero_division=0)),
                    'recall': float(recall_score(y_test, y_pred, zero_division=0)),
                    'f1': float(f1_score(y_test, y_pred, zero_prediction=0)),
                    'threshold': float(best_threshold)
                }

                mlflow.log_metrics(metrics)
                mlflow.log_params(best_params)

                #get confusion matrix

                cm = confusion_matrix(y_test, y_pred)
                plt.figure(figsize=(8, 6))
                plt.imshow(cm, interpolation='nearest', cmap=plt.cm.Blues)
                plt.title('Confusion Matrix')
                plt.colorbar()
                tick_marks = np.arange(2)
                plt.xticks(tick_marks, ['Not Fraud', 'Fraud'])
                plt.yticks(tick_marks, ['Not Fraud', 'Fraud'])

                for i in range(2):
                    for j in range(2):
                        plt.text(j, i, format(cm[i, j], 'd'), ha='center', va='center', color='red')

                plt.tight_layout()
                cm_filename = 'confusion_matrix.png'
                plt.savefig(cm_filename)
                mlflow.log_artifact(cm_filename)
                plt.close()

                # precision and recall curve
                plt.figure(figsize=(10, 6))
                plt.plot(recall_arr, precision_arr, marker='.', label='Precision-Recall-Curve')
                plt.xlabel('Recall')
                plt.ylabel('Precision')
                plt.title('Precision Recall Curve')
                plt.legend()
                pr_filename= 'precision_recall_curve.png'
                plt.savefig(pr_filename)
                mlflow.log_artifact(pr_filename)
                plt.close()

                signature = infer_signature(X_train, y_pred)
                mlflow.sklearn.log_model(
                    best_model,
                    artifact_path='model',
                    signature=signature,
                    registered_model_name='fraud_detection_model'
                )

                logger.info(f"Training successfully completed with metrics: {metrics}")

                return best_model, metrics
    
        except Exception as e:
            logger.error(f"Error occurred during model training: {e}", exec_info=True)
            raise