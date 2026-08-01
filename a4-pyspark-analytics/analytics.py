"""
PySpark batch analytics over a 2021 US flights dataset.

Runs two independent jobs against the same data, one per Spark API:

Problem 1 (RDD / MapReduce) -- reads ``flights_data.txt`` (one flight per line,
``date,airline,origin``) and counts, for every pair of airlines that operated
out of the same origin airport on the same day, how often that pair co-occurs.
Output: an RDD of ``((airline_a, airline_b), count)`` sorted by count descending
then by pair alphabetically (top 10 printed).

Problem 2 (DataFrame / Spark SQL) -- reads ``Dataset/Combined_Flights_2021.csv``
and answers four queries: the airline with the most cancellations in January
2021, the number of diverted flights in November 2021, the average airtime on
the Los Angeles -> New York route, and the count of unique dates with a missing
departure time. Results are printed to stdout.

Input paths and the Spark master default to local files / ``local[*]`` and can be
overridden with the AIRLINE_TXT_FILE, AIRLINE_CSV_FILE, and SPARK_CONTEXT
environment variables (loaded from a .env file if present).
"""

import os
from itertools import permutations, combinations
from dotenv import load_dotenv
from pyspark import RDD, SparkContext
from pyspark.sql import DataFrame, SparkSession


#temp_airline_textfile = '/content/drive/MyDrive/dataset/flights_data.txt'
#temp_airline_csvfile = '/content/drive/MyDrive/dataset/Combined_Flights_2021.csv'

temp_airline_textfile = r"flights_data.txt"
temp_airline_csvfile = r"Dataset/Combined_Flights_2021.csv"
default_spark_context = "local[*]"  # only update if you need
#######################################


### please don't update these lines ###
load_dotenv()
airline_textfile = os.getenv("AIRLINE_TXT_FILE", temp_airline_textfile)
airline_csvfile = os.getenv("AIRLINE_CSV_FILE", temp_airline_csvfile)
spark_context = os.getenv("SPARK_CONTEXT", default_spark_context)
#######################################


def co_occurring_airline_pairs_by_origin(flights_data: RDD) -> RDD:
    """
    Takes an RDD that represents the contents of the flights_data from txt file.
    Performs a series of MapReduce operations via PySpark to calculate
    the number of co-occurring airlines with same origin airports operating on the same date,
    determine count of such occurrences pairwise.
    Returns the results as an RDD sorted by the airline pairs alphabetically ascending (by first and then second value in the pair) with the counts in descending order.

    :param flights_data: RDD object of the contents of flights_data
    :return: RDD of pairs of airline and the number of occurrences
        Example output:     [((Airline_A, Airline_B), 3),
                             ((Airline_A, Airline_C), 2),
                             ((Airline_B, Airline_C), 1)]
    """
    # Step 1: Split the raw input by "," and map it in the form of key, value, where key is a tuple (date, origin) and value is airline
    # Output: List[str] for each element in the flights_data, e.g., [date, airline, origin]
    split_lines = flights_data.map(lambda line: line.split(","))
    # Output: [((str, str), str)], e.g., [((date, origin), airline)]
    mapped_data = split_lines.map(lambda fields: ((fields[0], fields[2]), fields[1]))

    # Step 2: Group the data by key and map the airlines into a list
    grouped_data = mapped_data.groupByKey()
    # Output: [((str, str), List[str])], e.g., [((date, origin), (airline1, airline2, ...))]
    grouped_by_date_origin = grouped_data.mapValues(list)

    # Step 3: Generate Unique combinations of airlines
    def generate_pairs(airlines):
        unique_airlines = set(airlines)
        return [tuple(sorted(pair)) for pair in combinations(unique_airlines, 2)]

    # Output: [((str, str), (str, str))], e.g., [((date, origin), (airline1, airline2))]
    airline_pairs = grouped_by_date_origin.flatMapValues(generate_pairs)

    # Step 4: Calculate the count of each unique pair and sort the output
    # Output: [((str, str), 1)], e.g., [((airline1, airline2), 1)]
    pair_counts = airline_pairs.map(lambda x: (x[1], 1))
    # Output: [((str, str), int)], e.g., [((airline1, airline2), count)]
    airline_pair_counts = pair_counts.reduceByKey(lambda a, b: a + b)

    # Step 5: Sort by count (descending) and then sort strings within each pair
    sorted_pairs = airline_pair_counts.map(
        lambda x: (tuple(sorted(x[0])), x[1])  # Ensure each pair's strings are sorted alphabetically
    ).sortBy(lambda x: (-x[1], x[0]))  # Sort by count (descending) and then by pair alphabetically

    return sorted_pairs


def air_flights_most_canceled_flights(flights: DataFrame) -> str:
    """
    Takes the flight data as a DataFrame and finds the airline that had the most canceled flights in January 2021.
    :param flights: Spark DataFrame of the flights CSV file.
    :return: The name of the airline with most canceled flights in January 2021.
    """
    most_canceled_airline = (
        flights.filter("Cancelled = 1 AND Month = 1")
        .groupBy("Airline")
        .count()
        .orderBy("count", ascending=False)
        .select("Airline")
        .first()["Airline"]
    )
    return most_canceled_airline


def air_flights_diverted_flights(flights: DataFrame) -> int:
    """
    Takes the flight data as a DataFrame and calculates the number of flights that were diverted in the period of
    1-30 Nov. 2021.
    :param flights: Spark DataFrame of the flights CSV file.
    :return: The number of diverted flights between 1-30 Nov. 2021.
    """
    result = flights.filter(
        "Diverted = 1 AND DayofMonth >= 1 AND DayofMonth <= 30 AND Month = 11"
    )
    return result.count()


def air_flights_avg_airtime(flights: DataFrame) -> float:
    """
    Takes the flight data as a DataFrame and calculates the average airtime of the flights from Los Angeles, CA to
    New York, NY.
    :param flights: Spark DataFrame of the flights CSV file.
    :return: The average airtime of the flights from Los Angeles, CA to
    New York, NY.
    """
    avg_airtime = (
        flights.filter(
            "OriginCityName = 'Los Angeles, CA' AND DestCityName = 'New York, NY' AND AirTime IS NOT NULL"
        )
        .agg({"AirTime": "avg"})
        .first()
        .asDict()["avg(AirTime)"]
    )
    return avg_airtime


def air_flights_missing_departure_time(flights: DataFrame) -> int:
    """
    Takes the flight data as a DataFrame and find the number of unique dates where the departure time (DepTime) is
    missing.
    :param flights: Spark DataFrame of the flights CSV file.
    :return: the number of unique dates where DepTime is missing.
    """
    missing_departure_dates_count = (
        flights.filter("DepTime IS NULL")
        .selectExpr("Year", "Month", "DayofMonth")
        .distinct()
        .count()
    )
    return missing_departure_dates_count


def main():
    # initialize SparkContext and SparkSession
    sc = SparkContext(spark_context)
    spark = SparkSession.builder.getOrCreate()

    print("########################## Problem 1 ########################")
    # problem 1: co-occurring operating flights with Spark and MapReduce
    # read the file
    flights_data = sc.textFile(airline_textfile)
    sorted_airline_pairs = co_occurring_airline_pairs_by_origin(flights_data)
    sorted_airline_pairs.persist()
    for pair, count in sorted_airline_pairs.take(10):
        print(f"{pair}: {count}")

    print("########################## Problem 2 ########################")
    # problem 2: PySpark DataFrame operations
    # read the file
    flights = spark.read.csv(airline_csvfile, header=True, inferSchema=True)
    print(
        "Q1:",
        air_flights_most_canceled_flights(flights),
        "had the most canceled flights in January 2021.",
    )
    print(
        "Q2:",
        air_flights_diverted_flights(flights),
        "flights were diverted between the period of 1st-30th November 2021.",
    )
    print(
        "Q3:",
        air_flights_avg_airtime(flights),
        "is the average airtime for flights that were flying from "
        "Los Angeles, CA to New York, NY",
    )
    print(
        "Q4:",
        air_flights_missing_departure_time(flights),
        "unique dates where departure time (DepTime) was not recorded.",
    )


if __name__ == "__main__":
    main()
