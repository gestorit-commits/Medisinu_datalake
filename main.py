from config.init_spark import init_spark,close_spark
from data.dispatcher import collect_tables

if __name__ == '__main__':

    spark = init_spark()


    if spark is not None:
        
        collect_tables(spark)

        close_spark(spark)







