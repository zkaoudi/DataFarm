"""
TPC-H table sizes per scale factor (CONFIG.DATA_ID), from which the label forecaster estimates the
cardinality of each operator of a Flink TPC-H job (PredictorFeatureExtraction.fill_cardinality).
"""

data_cardinality = {
    "1GB":{
        "customer": 150000,
        "lineitem": 6001215,
        "nation": 25,
        "orders": 1500000,
        "part": 200000,
        "partsupp": 800000,
        "supplier": 10000
    },

    "5GB":{
        "customer": 750000,
        "lineitem": 29999795,
        "nation": 25,
        "orders": 7500000,
        "part": 1000000,
        "partsupp": 4000000,
        "supplier": 50000
    },
    "10GB":{
        "customer": 1500000,
        "lineitem": 59986052,
        "nation": 25,
        "orders": 15000000,
        "part": 2000000,
        "partsupp": 8000000,
        "supplier": 100000
    },
    "50GB":{
        "customer": 7500000,
        "lineitem": 300005811,
        "nation": 25,
        "orders": 75000000,
        "part": 10000000,
        "partsupp": 40000000,
        "supplier": 500000
    }
}
