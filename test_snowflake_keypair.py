import snowflake.connector

connection = snowflake.connector.connect(
    account="QI82984.ap-southeast-7.aws",
    user="NALLAMOTHUPRAVEEN",
    role="ACCOUNTADMIN",
    warehouse="COMPUTE_WH",
    database="ATMOSYNC_DB",
    schema="RAW",
    private_key_file=r"C:\Users\nalla\.ssh\atmosync_snowflake_key.p8",
)

try:
    cursor = connection.cursor()
    cursor.execute("""
        SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(),
               CURRENT_DATABASE(), CURRENT_SCHEMA(),
               (SELECT COUNT(*) FROM ATMOSYNC_DB.RAW.SENSOR_READINGS)
    """)
    print("Snowflake connection successful:", cursor.fetchone())
    cursor.close()
finally:
    connection.close()