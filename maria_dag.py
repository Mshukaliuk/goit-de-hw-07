import random
import time
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

SCHEMA_NAME = 'hw7_Maria_medal_counts' 
CONN_ID = 'hw_7_Maria'

default_args = {
    'owner': 'maria',
    'start_date': datetime(2024, 5, 1),
    'retries': 1,
}

def pick_medal_func():
    return random.choice(['Bronze', 'Silver', 'Gold'])

def branch_func(ti):
    medal = ti.xcom_pull(task_ids='pick_medal')
    return f'calc_{medal}'

def generate_delay_func():
    # Set to 35 to demonstrate a "failed" sensor (timeout > 30s)
    # Set to 10 to demonstrate a "successful" sensor
    print("Generating delay...")
    time.sleep(35) 

with DAG(
    'maria_medal_counting_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['hw_07']
) as dag:

    # 1. Create Table
    create_table = MySqlOperator(
        task_id='create_table',
        mysql_conn_id=CONN_ID,
        sql=f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.maria_medal_results (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(10),
            count INT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )


    pick_medal = PythonOperator(
        task_id='pick_medal',
        python_callable=pick_medal_func
    )


    pick_branch = BranchPythonOperator(
        task_id='pick_medal_task',
        python_callable=branch_func
    )

    tasks = []
    for medal in ['Bronze', 'Silver', 'Gold']:
        t = MySqlOperator(
            task_id=f'calc_{medal}',
            mysql_conn_id=CONN_ID,
            sql=f"""
            INSERT INTO {SCHEMA_NAME}.maria_medal_results (medal_type, count, created_at)
            SELECT '{medal}', COUNT(*), NOW()
            FROM olympic_dataset.athlete_event_results
            WHERE medal = '{medal}';
            """
        )
        tasks.append(t)

    generate_delay = PythonOperator(
        task_id='generate_delay',
        python_callable=generate_delay_func,
        trigger_rule=TriggerRule.ONE_SUCCESS
    )

    
    check_for_correctness = SqlSensor(
        task_id='check_for_correctness',
        conn_id=CONN_ID,
        sql=f"SELECT 1 FROM {SCHEMA_NAME}.maria_medal_results WHERE created_at >= NOW() - INTERVAL 30 SECOND LIMIT 1;",
        timeout=30,
        poke_interval=5,
        mode='poke'
    )


    create_table >> pick_medal >> pick_branch
    pick_branch >> tasks  #  connects to the list 
    tasks >> generate_delay >> check_for_correctness