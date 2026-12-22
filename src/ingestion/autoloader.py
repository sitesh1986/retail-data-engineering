
from pyspark.sql import functions as F

class AutoloaderIngestion:
    def __init__(self,
                 spark,
                 dbutils,
                 storage_path,
                 state_path,
                 catalog,
                 schema
                 ):
        print("Initializing AutoloaderIngestion")
        self.spark = spark
        self.dbutils = dbutils
        self.storage_path = storage_path
        self.state_path = state_path
        self.catalog = catalog
        self.schema = schema
        
        
         # Discover datasets dynamically
    def discover_datasets(self, path=None, prefix=""):

        if path is None:
            path = self.storage_path

        datasets = []

        for item in self.dbutils.fs.ls(path):

            if item.isDir() and not item.name.startswith("_"):

                folder_name = item.name.rstrip("/")
                current_path = item.path

                children = self.dbutils.fs.ls(current_path)

                has_parquet = any(
                    not child.isDir()
                    and child.name.lower().endswith(".parquet")
                    for child in children
                )

                if has_parquet:

                    datasets.append({
                        "table_name": prefix + folder_name,
                        "source_path": current_path
                    })

                else:
                    datasets.extend(
                        self.discover_datasets(
                            current_path,
                            prefix + folder_name + "_"
                        )
                    )

        return datasets

    # Ingest data using Auto Loader
    def ingest_to_bronze(self, table_name, source_path):

        print(f"Starting ingestion: {table_name}")

        schema_path = (
            f"{self.state_path}/schema/{table_name}/"
        )

        checkpoint_path = (
            f"{self.state_path}/checkpoints/{table_name}/"
        )

        target_table = (
            f"{self.catalog}.{self.schema}.{table_name}"
        )

        # Read source using Auto Loader
        df = (
            self.spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.schemaLocation", schema_path)
            .load(source_path)
        )

        # Add ingestion metadata
        df_bronze = (
            df
            .withColumn(
                "ingestion_time",
                F.current_timestamp()
            )
            .withColumn(
                "source_file",
                F.col("_metadata.file_path")
            )
        )

        # Write to managed Delta table
        query = (
            df_bronze.writeStream
            .format("delta")
            .option("checkpointLocation", checkpoint_path)
            .outputMode("append")
            .trigger(availableNow=True)
            .toTable(target_table)
        )

        query.awaitTermination()

        print(f"Completed ingestion: {target_table}")
