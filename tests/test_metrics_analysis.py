import csv
from benchmark.analyze_results import summarize, nearest, throughput_summary

def test_nearest_rank_known_dataset():
    values=[1,2,3,4,5,6,7,8,9,10]
    assert nearest(values,.50)==5
    assert nearest(values,.95)==10

def test_empty_summary_stays_empty():
    result=summarize([])
    assert result['sample_count']==0 and result['mean'] is None

def test_throughput_aggregates_elapsed_time_across_runs():
    rows=[{'run_id':'a','elapsed_seconds':'2','x':1},{'run_id':'a','elapsed_seconds':'2','x':2},
          {'run_id':'b','elapsed_seconds':'4','x':1},{'run_id':'b','elapsed_seconds':'4','x':2},{'run_id':'b','elapsed_seconds':'4','x':3}]
    total, runs=throughput_summary(rows)
    assert total == 5/6
    assert [r['throughput_messages_per_second'] for r in runs] == [1.0,.75]
