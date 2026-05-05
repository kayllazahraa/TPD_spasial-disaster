from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta

# === Konfigurasi ===
BASE_DIR = "/home/kayllazahraa/project_tpd/scripts"
SPARK_SETUP = """
    export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
    export PATH=$JAVA_HOME/bin:$PATH
    unset SPARK_HOME
"""
PYTHON_LOAD_ENV = '/home/kayllazahraa/load_env/bin/python'

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2025, 10, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'etl_kebencanaan',
    default_args=default_args,
    description='Orkestrasi ETL Modular (Project TPD)',
    schedule='0 0 1,11,21 * *',
    catchup=False,
    tags=['kebencanaan', 'etl', 'spark', 'proyeksi ekonomi']
)

# === Definisi Task ===
start_pipeline = EmptyOperator(task_id='start_pipeline', dag=dag)
wait_for_extract = EmptyOperator(task_id='wait_for_extract', dag=dag)
wait_for_preprocess = EmptyOperator(task_id='wait_for_preprocess', dag=dag)
wait_for_computation = EmptyOperator(task_id='wait_for_computation', dag=dag)
wait_for_dimensions = EmptyOperator(task_id='wait_for_dimensions', dag=dag)
end_pipeline = EmptyOperator(task_id='end_pipeline', dag=dag)

# === Extract ===
extract_mysql = BashOperator(
    task_id='extract_mysql',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/extract/extract_mysql.py",
    dag=dag,
)

extract_gee = BashOperator(
    task_id='extract_gee',
    bash_command=f'python {BASE_DIR}/extract/extract_gee.py',
    dag=dag,
)

# === TRANSFORM: Preprocessing ===
clean_cdr = BashOperator(
    task_id='clean_cdr',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/transform/01_preprocessing/clean_cdr.py",
    dag=dag,
)

clean_ntl = BashOperator(
    task_id='clean_ntl',
    bash_command=f'python {BASE_DIR}/transform/01_preprocessing/clean_ntl.py',
    dag=dag,
)

clean_bencana = BashOperator(
    task_id='clean_bencana',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/transform/01_preprocessing/clean_bencana.py",
    dag=dag,
)

clean_wilayah = BashOperator(
    task_id='clean_wilayah',
    bash_command=f'python {BASE_DIR}/transform/01_preprocessing/clean_wilayah.py',
    dag=dag,
)

# === TRANSFORM: Komputasi ===
calc_mobility = BashOperator(
    task_id='calc_mobility',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/transform/02_komputasi/calc_mobility.py",
    dag=dag,
)

calc_severity_score = BashOperator(
    task_id='calc_severity_score',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/transform/02_komputasi/calc_severity_score.py",
    dag=dag,
)

calc_ntl_score = BashOperator(
    task_id='calc_ntl_score',
    bash_command=f'python {BASE_DIR}/transform/02_komputasi/calc_ntl_score.py',
    dag=dag,
)

# === TRANSFORM: Dimension Table ===
build_dim_waktu = BashOperator(
    task_id='build_dim_waktu',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts//transform/03_dimensi/build_dim_waktu.py",
    dag=dag,
)

build_dim_wilayah = BashOperator(
    task_id='build_dim_wilayah',
    bash_command=f'python {BASE_DIR}/transform/03_dimensi/build_dim_wilayah.py',
    dag=dag,
)

build_dim_bencana = BashOperator(
    task_id='build_dim_bencana',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/transform/03_dimensi/build_dim_bencana.py",
    dag=dag,
)

# === TRANSFORM: Fact Table ===
build_fact_table = BashOperator(
    task_id='build_fact_table',
    bash_command=f"{SPARK_SETUP} /home/kayllazahraa/airflow_env/bin/python /home/kayllazahraa/project_tpd/scripts/transform/04_merge/build_fact_table.py",
    dag=dag,
)

# === Load ===
load_postgres = BashOperator(
    task_id='load_postgres',
    bash_command=f'{PYTHON_LOAD_ENV} {BASE_DIR}/load/load_postgres.py',
    dag=dag,
)

# === Checkpoint ===
start_pipeline >> [extract_mysql, extract_gee]

[extract_mysql, extract_gee] >> wait_for_extract

wait_for_extract >> [clean_cdr, clean_ntl, clean_bencana, clean_wilayah]
[clean_cdr, clean_ntl, clean_bencana, clean_wilayah] >> wait_for_preprocess

wait_for_preprocess >> [calc_mobility, calc_severity_score, calc_ntl_score]
[calc_mobility, calc_severity_score, calc_ntl_score] >> wait_for_computation

wait_for_computation >> [build_dim_waktu, build_dim_wilayah, build_dim_bencana]
[build_dim_waktu, build_dim_wilayah, build_dim_bencana] >> wait_for_dimensions

wait_for_dimensions >> build_fact_table >> load_postgres >> end_pipeline