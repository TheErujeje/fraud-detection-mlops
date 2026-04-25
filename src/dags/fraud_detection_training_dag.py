from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
import logging


logger = logging.getLogger(__name__)

default_args = {
    'owner': 'uche',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 18),
    # 'execution_timeout': timedelta(minutes=60),
    'max_active_runs': 1
}

def _train_model(**context):
    """ Airflow wrapper for training tasks"""
    from fraud_detection_training import FraudDetectionTraining
    try:
        logger.info("Starting model training...")
        trainer = FraudDetectionTraining()

        model, precision = trainer.train_model()

        return {'status': 'success', 'precision': precision}
    except Exception as e:
        logger.error(f"Error during model training: {e}", exc_info=True)
        raise AirflowException(f"Model training failed: {e}")


with DAG(
    dag_id='fraud_detection_training',
    default_args=default_args,
    description='Fraud detection model training pipeline',
    schedule_interval='0 3 * * *',  # Daily at 3 AM
    catchup=False,
    tags=['fraud', 'ML']
) as dag:
    
    validate_environment = BashOperator(
        task_id='validate_environment',
        bash_command='''
        echo "Validating environment variables..." 
        test -f /app/config.yaml &&
        test -f /app/.env &&
        echo "Environment validation successful."
        '''
    )

    training_task = PythonOperator(
        task_id='execute_training',
        python_callable=_train_model,
        provide_context=True
    )

    cleanup_task = BashOperator(
        task_id='cleanup_resources',
        bash_command='rm -rf /app/tmp/*.pkl',
        trigger_rule='all_done'  # Ensure cleanup runs even if training fails
    )

    validate_environment >> training_task >> cleanup_task

    # Documentation
    dag.doc_md = """
        ## Fraud Detection Model Training Pipeline 

        Daily training of fraud detection model using:
         - Training data from Kafka
         - XGBoost classifier with precision optimization
         - Mlflow for experiment tracking

        """

