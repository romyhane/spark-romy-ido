import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: ex4_longest_word <bucket/path>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("ex4-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    words = text_file.flatMap(lambda line: line.split(" ")) \
        .map(lambda w: w.strip(".,")) \
        .filter(lambda w: w.isalpha())

    longest = words.reduce(lambda a, b: a if len(a) >= len(b) else b)

    print("--------------------------------------------")
    print("Longest word:", longest, "(", len(longest), "letters)")
    print("--------------------------------------------")
