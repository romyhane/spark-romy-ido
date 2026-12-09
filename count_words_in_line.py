import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: count_words_in_line <bucket/path>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("count-words-in-line")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    line_counts = text_file.map(lambda line: (line, len(line.split())))
    best = line_counts.reduce(lambda a, b: a if a[1] >= b[1] else b)

    print("--------------------------------------------")
    print("Max words in a single line:", best[1])
    print("The line:", best[0])
    print("--------------------------------------------")
