import json 
import apache_beam as beam
import time
import argparse
from apache_beam.options.pipeline_options import PipelineOptions
from datetime import datetime, timezone
from apache_beam.io import WriteToBigQuery
from apache_beam.transforms import window
from apache_beam.options.pipeline_options import GoogleCloudOptions
from apache_beam.options.pipeline_options import StandardOptions
from apache_beam.runners import dataflow, direct

def run():

    """Runs Apache Beam Script using Dataflow Runner"""


    # Command line arguments
    parser = argparse.ArgumentParser(description='Load from Json into BigQuery')
    parser.add_argument('--project',required=True, help='Specify Google Cloud project')
    parser.add_argument('--region', required=True, help='Specify Google Cloud region')
    parser.add_argument('--staging_location', required=True, help='Specify Cloud Storage bucket for staging')
    parser.add_argument('--temp_location', required=True, help='Specify Cloud Storage bucket for temp')
    parser.add_argument('--runner', required=True, help='Specify Apache Beam Runner')

    opts = parser.parse_args()

    # Setting up the Beam pipeline options
    options = PipelineOptions()
    options.view_as(GoogleCloudOptions).project = opts.project
    options.view_as(GoogleCloudOptions).region = opts.region
    options.view_as(GoogleCloudOptions).staging_location = opts.staging_location
    options.view_as(GoogleCloudOptions).temp_location = opts.temp_location
    options.view_as(GoogleCloudOptions).job_name = '{0}{1}'.format('gears-pipeline',time.time_ns())
    options.view_as(StandardOptions).runner = opts.runner
    options.view_as(StandardOptions).streaming = True
            

    class ParseJson(beam.DoFn):
        def process(self, element):
            record = json.loads(element.decode("utf-8"))
            yield record 

    class EventTimeStamping(beam.DoFn):
        def process(self,record):
            event_ts = datetime.fromisoformat(record["event_time"])
            yield window.TimestampedValue(record, event_ts.timestamp())
    
    class AddProcessingTime(beam.DoFn):
        def process(self, record):
            record["processing_time"] = datetime.now(timezone.utc).isoformat()
            yield record

    class QualityChecks(beam.DoFn):
        def process(self, record):
            if record.get("player_id"):
                yield record

    class FilterQuitters(beam.DoFn):
        def process(self, record):
            if record.get("quit") == 'No':
                yield record




    table = f'{opts.project}.gears_dataset.raw_gears_table'
    topic = f"projects/{opts.project}/topics/gears-topic"
    schema = {
        "fields" : [
            {"name": "player_id", "type": "STRING"},
            {"name": "eliminations", "type": "INTEGER"},
            {"name": "deaths", "type": "INTEGER"},
            {"name": "score", "type": "INTEGER"},
            {"name": "quit", "type": "STRING"},
            {"name": "win_or_loss", "type": "STRING"},
            {"name": "region", "type": "STRING"},
            {"name": "event_time", "type": "TIMESTAMP"},
            {"name": "processing_time", "type": "TIMESTAMP"}
        ]
    }





    with beam.Pipeline(options=options) as p:
        (
            p
            | "Read Data" >> beam.io.ReadFromPubSub(topic=topic)
            | "Parse JSON" >> beam.ParDo(ParseJson())
            | "Event Timestamping" >> beam.ParDo(EventTimeStamping())
            | "Add Processing Time" >> beam.ParDo(AddProcessingTime())
            | "Quality Check" >> beam.ParDo(QualityChecks())
            | "Filter Quitters" >> beam.ParDo(FilterQuitters())
            | "Emit to BigQuery" >> WriteToBigQuery(
                table=table,
                schema=schema,
                create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                method=WriteToBigQuery.Method.STREAMING_INSERTS
            )
        )


if __name__ == '__main__':
    run()