import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.io import WriteToBigQuery

project="project-bb885080-1abb-4cf9-9a9"
table = f'{project}.gears_dataset.raw_gears_table'
schema = {
    "fields" : [
        {"name": "player_id", "type": "STRING"},
        {"name": "eliminations", "type": "INTEGER"},
        {"name": "deaths", "type": "INTEGER"},
        {"name": "score", "type": "INTEGER"},
        {"name": "event_time", "type": "TIMESTAMP"},
        {"name": "quit", "type": "STRING"},
        {"name": "win_or_loss", "type": "STRING"},
        {"name": "region", "type": "STRING"}  
    ]
}

options = PipelineOptions(
    runner="DirectRunner",
    project=project,
    region="us-east5",
    temp_location="gs://gears-bucket-/tmp",
    staging_location="gs://gears-bucket/staging",
    streaming=True,
    num_workers=2,
    max_num_workers=2,
    machine_type="n1-standard-1"
)

class QualityChecks(beam.DoFn):
    def process(self,key):
        if key["player_id"] != None:
            yield key

class FilterQuitters(beam.DoFn):
    def process(self, elt):
        if elt['Quit'] == 'No':
            yield elt

with beam.Pipeline(options) as p:
    (
        p
        | "Read Data" >> beam.io.ReadFromPubSub(topic=f"projects/{project}/topics/gears-topic")
        | "Quality Check" >> beam.ParDo(QualityChecks())
        | "Filter Quitters" >> beam.ParDo(FilterQuitters())
        | "BigQuery" >> WriteToBigQuery(
            table=table,
            schema=schema,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            method=WriteToBigQuery.Method.STREAMING_INSERTS
        )
    )
