"""Paste/run in the existing Databricks workspace with an existing `spark` session.

Read-only table profiling; does not rerun or mutate pipeline tables.
This utility has not been executed against a cloud workspace by this audit.
"""
import json
from datetime import datetime,timezone

TABLES=[f'ecommerce.{layer}.{prefix}_{name}'for layer,prefix in [('bronze','brz'),('silver','slv')]for name in ('brands','category','products','customers','calendar','order_items')]+['ecommerce.gold.gld_dim_products','ecommerce.gold.gld_dim_customers','ecommerce.gold.gld_dim_calendar','ecommerce.gold.gld_fact_order_items']

def collect_workspace(spark):
    from pyspark.sql import functions as F
    result={'utc':datetime.now(timezone.utc).isoformat(),'sparkVersion':spark.version,'tables':[], 'limitations':['Counts describe current saved tables, not per-rule rows removed.','Collection performs read-only full-table scans; runtime is collection cost, not original ETL stage duration.','Verify product table catalog: notebook SQL target gold.gld_dim_products depends on current catalog.']}
    for name in TABLES:
        try:
            frame=spark.table(name)
            metrics=frame.agg(F.count(F.lit(1)).alias('rows'),*[F.sum(F.col(c).isNull().cast('long')).alias('null_'+c)for c in frame.columns]).first().asDict()
            entry={'table':name,'schema':frame.schema.jsonValue(),'metrics':metrics,'candidateKeyChecks':[]}
            for keys in (['product_id'],['customer_id'],['date'],['order_id','item_seq']):
                if all(c in frame.columns for c in keys):
                    groups=frame.groupBy(*keys).count().where(F.col('count')>1)
                    values=groups.agg(F.count(F.lit(1)).alias('duplicateKeyGroups'),F.sum(F.col('count')-1).alias('extraRows')).first().asDict()
                    entry['candidateKeyChecks'].append({'keys':keys,'counts':values,'note':'Candidate key only; order_id+item_seq is order-item grain. Product/customer are not unique keys in a fact.'})
            result['tables'].append(entry)
        except Exception as error:result['tables'].append({'table':name,'error':str(error)})
    return result

# In a Databricks Python cell, after defining/importing this function:
# evidence = collect_workspace(spark)
# print(json.dumps(evidence, indent=2, default=str))
# Export that JSON with the code revision and source-file inventory.
