# Outside the package on purpose: flink run puts the script's directory on sys.path.
from airque_stream.flink_job import main

main()
