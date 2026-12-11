import delta
import utils
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window

class Ingestor:
    def __init__(self, spark, catalog, schemaname, tablename, data_format):
        self.catalog    = catalog
        self.spark      = spark
        self.schemaname = schemaname
        self.tablename  = tablename
        self.format     = data_format
        self.set_schema()

    def set_schema(self):
        self.data_schema = utils.import_schema(self.tablename)
    
    def load(self, path):
        df = (self.spark.read
                  .format(self.format)
                  .option("sep", ";")
                  .option("header", True)
                  .schema(self.data_schema)
                  .load(path))
        return df
    
    def save(self, df):
        table_name = f"{self.catalog}.{self.schemaname}.{self.tablename}"
        (df.coalesce(1)
            .write
            .format("delta")
            .mode("overwrite")
            .option("delta.enableChangeDataFeed", "true")
            .saveAsTable(table_name))
        # Ensure CDF is enabled on existing tables (overwrite preserves prior table properties)
        self.spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = true)")
    
    def execute(self, path):
        df = self.load(path)
        return self.save(df)


class IngestorCDC(Ingestor):
    def __init__(self, spark, catalog, schemaname, tablename, data_format, id_field, timestamp_field):
        super().__init__(spark, catalog, schemaname, tablename, data_format)
        self.id_field        = id_field
        self.timestamp_field = timestamp_field
        self.set_deltatable()

    def set_deltatable(self):
        tablename = f"{self.catalog}.{self.schemaname}.{self.tablename}"
        self.deltatable = delta.DeltaTable.forName(self.spark, tablename)

    def upsert(self, df):
        if self.timestamp_field:
            window_spec = Window.partitionBy(self.id_field).orderBy(
                col(self.timestamp_field).desc()
            )
            df_cdc = (df.withColumn("row_number", row_number().over(window_spec))
                        .filter(col("row_number") == 1)
                        .drop("row_number"))
        else:
            df_cdc = df.dropDuplicates([self.id_field])

        (self.deltatable.alias("b")
         .merge(df_cdc.alias("d"), f"b.{self.id_field} = d.{self.id_field}")
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())

    def load(self, path):
        df = (self.spark
                  .readStream
                  .format("cloudFiles")
                  .option("cloudFiles.format", "csv")
                  .option("sep", ";")
                  .option("header", True)
                  .schema(self.data_schema)
                  .load(path))
        
        return df
    
    def save(self, df):
        stream = (df.writeStream
          .option("checkpointLocation", f"/Volumes/workspace/{self.schemaname}/cdc/checkpoint_{self.tablename}/")
          .foreachBatch(lambda df, batch_id: self.upsert(df))
          .trigger(availableNow=True))

        return stream
    
class IngestorCDF(IngestorCDC):
    def __init__(self, spark, catalog, schemaname, tablename, id_field):
        super().__init__(spark=spark, 
                         catalog=catalog, 
                         schemaname=schemaname, 
                         tablename=tablename, 
                         data_format="delta", 
                         id_field=id_field, 
                         timestamp_field='_commit_timestamp')
        
        self.set_query()        
        self.checkpoint = f"/Volumes/workspace/upsell/cdc/silver_{tablename}_checkpoint/"

    def set_schema(self):
        return None
    
    def set_query(self):
        query = utils.import_query(f"{self.tablename}.sql")
        self.from_table     = utils.extract_from(query=query)
        self.original_query = query
        self.query          = utils.format_query_cdf(query, "{df}")

    def load(self):
        df = (self.spark.readStream
                   .format("delta")
                   .option("readChangeFeed", "true")
                   .table(self.from_table))
        return df
    
    def save(self, df):
        stream = (df.writeStream
                    .option("checkpointLocation", self.checkpoint)
                    .foreachBatch(lambda df, batch_id: self.upsert(df))
                    .trigger(availableNow=True))
        return stream.start()
    
    def upsert(self, df):
        df.createOrReplaceTempView(f"silver_{self.tablename}")

        # Obter a última informação válida do ID.
        query_last = f"""
        SELECT *
        FROM silver_{self.tablename}
        where _change_type <> 'update_preimage'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY {self.id_field} ORDER BY _commit_timestamp DESC) = 1
        """
        df_last   = self.spark.sql(query_last)
        df_upsert = self.spark.sql(self.query, df=df_last)

        (self.deltatable
             .alias("s")
             .merge(df_upsert.alias("d"), f"s.{self.id_field} = d.{self.id_field}")
             .whenMatchedDelete(condition = "d._change_type = 'delete'")
             .whenMatchedUpdateAll(condition = "d._change_type = 'update_postimage'")
             .whenNotMatchedInsertAll(condition = "d._change_type = 'insert' OR d._change_type = 'update_postimage'")
             .execute())
        
    def execute(self):
        df = self.load()
        return self.save(df)
    
class IngestorCubo:
    def __init__(self, spark, catalog, schemaname, tablename):
        self.spark      = spark
        self.catalog    = catalog
        self.schemaname = schemaname
        self.tablename  = tablename
        self.table      = f"{self.catalog}.{self.schemaname}.{self.tablename}"
        self.set_query()

    def set_query(self):
        self.query = utils.import_query(f"{self.tablename}.sql")
        
    # **kwargs: Passar uma quantidade indefinida de parâmetros na função, sem precisar declarar.
    def load(self, **kwargs):
        df = self.spark.sql(self.query.format(**kwargs))
        return df

    def save(self, df, dt_ref):
        (df.write
           .mode("overwrite")
           .option("replaceWhere", f"dtRef = '{dt_ref}'")
           .saveAsTable(self.table))
    
    # Função de reprocessamento
    def backfill(self, dt_start, dt_stop):
        import tqdm
        dates = utils.date_range(dt_start, dt_stop)
        for dt in tqdm.tqdm(dates):
            df = self.load(dt_ref=dt)
            self.save(df=df, dt_ref=dt)
