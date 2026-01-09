CREATE TABLE `project-bb885080-1abb-4cf9-9a9.gears_dataset.raw_gears_table` (
  player_id STRING,
  eliminations INT64,
  deaths INT64,
  score INT64,
  quit STRING,
  win_or_loss STRING,
  region STRING,
  event_time TIMESTAMP,
  processing_time TIMESTAMP
)

PARTITION BY DATE(event_time)
CLUSTER BY player_id;