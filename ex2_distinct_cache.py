import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: ex2_distinct_cache <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex2-distinct-cache")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("hdfs://" + sys.argv[1])

    # best place to put cache because its reused by both actions below.
    words = text_file.flatMap(lambda line: line.split(" "))
    words.cache()

    distinct_words = words.distinct().count()

    counts = words.map(lambda word: (word, 1)) \
        .reduceByKey(lambda a, b: a + b) \
        .filter(lambda x: len(x[0]) > 5)

    top = counts.takeOrdered(40, key=lambda x: -x[1])
    print("--------------------------------------------")
    print(*top, sep="\n")
    print("--------------------------------------------")
    print("Total distinct words:", distinct_words)
    print("--------------------------------------------")
