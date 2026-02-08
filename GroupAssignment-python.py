# Databricks notebook source
# MAGIC %md
# MAGIC # Data-Intensive Programming - Group assignment
# MAGIC
# MAGIC This is the **Python** version of the assignment. Switch to the Scala version, if you want to do the assignment in Scala.
# MAGIC
# MAGIC In all tasks, add your solutions to the cells following the task instructions. You are free to add new cells if you want.<br>
# MAGIC The example outputs, and some additional hints are given in a separate notebook in the same folder as this one.
# MAGIC
# MAGIC Don't forget to **submit your solutions to Moodle** once your group is finished with the assignment.
# MAGIC
# MAGIC ## Basic tasks (compulsory)
# MAGIC
# MAGIC There are in total nine basic tasks that every group must implement in order to have an accepted assignment.
# MAGIC
# MAGIC The basic task 1 is a separate task, and it deals with video game sales data. The task asks you to do some basic aggregation operations with Spark data frames.
# MAGIC
# MAGIC The other basic coding tasks (basic tasks 2-8) are all related and deal with data from [https://figshare.com/collections/Soccer_match_event_dataset/4415000/5](https://figshare.com/collections/Soccer_match_event_dataset/4415000/5) that contains information about events in [football](https://en.wikipedia.org/wiki/Association_football) matches in five European leagues during the season 2017-18. The tasks ask you to calculate the results of the matches based on the given data as well as do some further calculations. Special knowledge about football or the leagues is not required, and the task instructions should be sufficient in order to gain enough context for the tasks.
# MAGIC
# MAGIC Finally, the basic task 9 asks some information on your assignment working process.
# MAGIC
# MAGIC ## Advanced tasks (optional)
# MAGIC
# MAGIC There are in total of four advanced tasks that can be done to gain some course points. Despite the name, the advanced tasks may or may not be harder than the basic tasks.
# MAGIC
# MAGIC The advanced task 1 asks you to do all the basic tasks in an optimized way. It is possible that you gain some points from this without directly trying by just implementing the basic tasks efficiently. Logic errors and other issues that cause the basic tasks to give wrong results will be taken into account in the grading of the first advanced task. A maximum of 2 points will be given based on advanced task 1.
# MAGIC
# MAGIC The other three advanced tasks are separate tasks and their implementation does not affect the grade given for the advanced task 1.<br>
# MAGIC Only two of the three available tasks will be graded and each graded task can provide a maximum of 2 points to the total.<br>
# MAGIC If you attempt all three tasks, clearly mark which task you want to be used in the grading. Otherwise, the grader will randomly pick two of the tasks and ignore the third.
# MAGIC
# MAGIC Advanced task 2 continues with the football data and contains further questions that are done with the help of some additional data.<br>
# MAGIC Advanced task 3 deals with some image data and the questions are mostly related to the colors of the pixels in the images.<br>
# MAGIC Advanced task 4 asks you to do some classification related machine learning tasks with Spark.
# MAGIC
# MAGIC It is possible to gain partial points from the advanced tasks. I.e., if you have not completed the task fully but have implemented some part of the task, you might gain some appropriate portion of the points from the task. Logic errors, very inefficient solutions, and other issues will be taken into account in the task grading.
# MAGIC
# MAGIC ## Assignment grading
# MAGIC
# MAGIC Failing to do the basic tasks, means failing the assignment and thus also failing the course!<br>
# MAGIC "A close enough" solutions might be accepted => even if you fail to do some parts of the basic tasks, submit your work to Moodle.
# MAGIC
# MAGIC Accepted assignment submissions will be graded from 0 to 6 points.
# MAGIC
# MAGIC The maximum grade that can be achieved by doing only the basic tasks is 2/6 points (through advanced task 1).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Short summary
# MAGIC
# MAGIC ##### Minimum requirements (points: 0-2 out of maximum of 6):
# MAGIC
# MAGIC - All basic tasks implemented (at least in "a close enough" manner)
# MAGIC - Moodle submission for the group
# MAGIC
# MAGIC ##### For those aiming for higher points (0-6):
# MAGIC
# MAGIC - All basic tasks implemented
# MAGIC - Optimized solutions for the basic tasks (advanced task 1) (0-2 points)
# MAGIC - Two of the other three advanced tasks (2-4) implemented
# MAGIC     - Clearly marked which of the two tasks should be graded
# MAGIC     - Each graded advanced task will give 0-2 points
# MAGIC - Moodle submission for the group

# COMMAND ----------

# import statements for the entire notebook
# add anything that is required here

import re
from typing import Dict, List, Tuple

from pyspark.sql import functions as f
from pyspark.sql import Window
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, DateType, DoubleType, IntegerType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 1 - Video game sales data
# MAGIC
# MAGIC The CSV file `assignment/sales/video_game_sales.csv` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) contains video game sales data (based on [https://www.kaggle.com/datasets/patkle/video-game-sales-data-from-vgchartzcom](https://www.kaggle.com/datasets/patkle/video-game-sales-data-from-vgchartzcom)).
# MAGIC
# MAGIC Load the data from the CSV file into a data frame. The column headers and the first few data lines should give sufficient information about the source dataset. The numbers in the sales columns are given in millions.
# MAGIC
# MAGIC Using the data, find answers to the following:
# MAGIC
# MAGIC - Which publisher has the highest total sales in video games in North America considering games released in years 2006-2015?
# MAGIC - How many titles in total for this publisher do not have sales data available for North America considering games released in years 2006-2015?
# MAGIC - Separating games released in different years and considering only this publisher and only games released in years 2006-2015, what are the total sales, in North America and globally, for each year?
# MAGIC     - I.e., what are the total sales (in North America and globally) for games released by this publisher in year 2006? And the same for year 2007? ...
# MAGIC

# COMMAND ----------

# Explicit schema for the dataset
schema = StructType([
    StructField("title", StringType(), True),
    StructField("publisher", StringType(), True),
    StructField("developer", StringType(), True),
    StructField("release_date", DateType(), True),
    StructField("platform", StringType(), True),
    StructField("total_sales", DoubleType(), True),
    StructField("na_sales", DoubleType(), True),
    StructField("japan_sales", DoubleType(), True),
    StructField("pal_sales", DoubleType(), True),
    StructField("other_sales", DoubleType(), True),
    StructField("user_score", DoubleType(), True),
    StructField("critic_score", DoubleType(), True)
])

required_columns = ["publisher", "release_date", "na_sales", "total_sales"]

# Load the dataset with explicit schema and necessary options
file_csv = "abfss://shared@tunics320f2024gen2.dfs.core.windows.net/assignment/sales/video_game_sales.csv"

salesDF = spark.read \
    .option("header", "true") \
    .option("sep", "|") \
    .schema(schema) \
    .csv(file_csv) \
    .select(*required_columns)

# Extract the year as a new column and filter early for the required range (2006-2015)
sales0615DF = salesDF.withColumn("year", f.year("release_date")) \
                      .filter((f.col("year") >= 2006) & (f.col("year") <= 2015))

# Find the publisher with the highest North America sales
bestPublisherDF: DataFrame = sales0615DF.groupBy("publisher") \
    .agg(f.sum("na_sales").alias("total_na_sales")) \
    .orderBy(f.col("total_na_sales").desc()) \
    .limit(1)

bestNAPublisher: str = bestPublisherDF.select("publisher").first()["publisher"]

# Filter to games by the best North America publisher
bestNADF: DataFrame = sales0615DF.filter(f.col("publisher") == bestNAPublisher)

# Count titles with missing North America sales data
titlesWithMissingSalesData: int = bestNADF.filter(f.col("na_sales").isNull()).count()

# Aggregate yearly sales for North America and globally
bestNAPublisherSales: DataFrame = bestNADF.groupBy("year").agg(
    f.round(f.sum("na_sales"), 2).alias("na_total"),
    f.round(f.sum("total_sales"), 2).alias("global_total")
).orderBy("year")

print(f"The publisher with the highest total video game sales in North America is: '{bestNAPublisher}'")
print(f"The number of titles with missing sales data for North America: {titlesWithMissingSalesData}")
print("Sales data for the publisher:")
bestNAPublisherSales.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 2 - Event data from football matches
# MAGIC
# MAGIC A parquet file in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) at folder `assignment/football/events.parquet` based on [https://figshare.com/collections/Soccer_match_event_dataset/4415000/5](https://figshare.com/collections/Soccer_match_event_dataset/4415000/5) contains information about events in [football](https://en.wikipedia.org/wiki/Association_football) matches during the season 2017-18 in five European top-level leagues: English Premier League, Italian Serie A, Spanish La Liga, German Bundesliga, and French Ligue 1.
# MAGIC
# MAGIC #### Background information
# MAGIC
# MAGIC In the considered leagues, a season is played in a double round-robin format where each team plays against all other teams twice. Once as a home team in their own stadium and once as an away team in the other team's stadium. A season usually starts in August and ends in May.
# MAGIC
# MAGIC Each league match consists of two halves of 45 minutes each. Each half runs continuously, meaning that the clock is not stopped when the ball is out of play. The referee of the match may add some additional time to each half based on game stoppages. \[[https://en.wikipedia.org/wiki/Association_football#90-minute_ordinary_time](https://en.wikipedia.org/wiki/Association_football#90-minute_ordinary_time)\]
# MAGIC
# MAGIC The team that scores more goals than their opponent wins the match.
# MAGIC
# MAGIC **Columns in the data**
# MAGIC
# MAGIC Each row in the given data represents an event in a specific match. An event can be, for example, a pass, a foul, a shot, or a save attempt.
# MAGIC
# MAGIC Simple explanations for the available columns. Not all of these will be needed in this assignment.
# MAGIC
# MAGIC | column name | column type | description |
# MAGIC | ----------- | ----------- | ----------- |
# MAGIC | competition | string | The name of the competition |
# MAGIC | season | string | The season the match was played |
# MAGIC | matchId | integer | A unique id for the match |
# MAGIC | eventId | integer | A unique id for the event |
# MAGIC | homeTeam | string | The name of the home team |
# MAGIC | awayTeam | string | The name of the away team |
# MAGIC | event | string | The main category for the event |
# MAGIC | subEvent | string | The subcategory for the event |
# MAGIC | eventTeam | string | The name of the team that initiated the event |
# MAGIC | eventPlayerId | integer | The id for the player who initiated the event |
# MAGIC | eventPeriod | string | `1H` for events in the first half, `2H` for events in the second half |
# MAGIC | eventTime | double | The event time in seconds counted from the start of the half |
# MAGIC | tags | array of strings | The descriptions of the tags associated with the event |
# MAGIC | startPosition | struct | The event start position given in `x` and `y` coordinates in range \[0,100\] |
# MAGIC | enPosition | struct | The event end position given in `x` and `y` coordinates in range \[0,100\] |
# MAGIC
# MAGIC The used event categories can be seen from `assignment/football/metadata/eventid2name.csv`.<br>
# MAGIC And all available tag descriptions from `assignment/football/metadata/tags2name.csv`.<br>
# MAGIC You don't need to access these files in the assignment, but they can provide context for the following basic tasks that will use the event data.
# MAGIC
# MAGIC #### The task
# MAGIC
# MAGIC In this task you should load the data with all the rows into a data frame. This data frame object will then be used in the following basic tasks 3-8.

# COMMAND ----------

file_parquet = "abfss://shared@tunics320f2024gen2.dfs.core.windows.net/assignment/football/events.parquet"
eventDF: DataFrame = spark.read \
                      .parquet(file_parquet)                     

# Test
# columnCount: int = eventDF.count()
# print(columnCount)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 3 - Calculate match results
# MAGIC
# MAGIC Create a match data frame for all the matches included in the event data frame created in basic task 2.
# MAGIC
# MAGIC The resulting data frame should contain one row for each match and include the following columns:
# MAGIC
# MAGIC | column name   | column type | description |
# MAGIC | ------------- | ----------- | ----------- |
# MAGIC | matchId       | integer     | A unique id for the match |
# MAGIC | competition   | string      | The name of the competition |
# MAGIC | season        | string      | The season the match was played |
# MAGIC | homeTeam      | string      | The name of the home team |
# MAGIC | awayTeam      | string      | The name of the away team |
# MAGIC | homeTeamGoals | integer     | The number of goals scored by the home team |
# MAGIC | awayTeamGoals | integer     | The number of goals scored by the away team |
# MAGIC
# MAGIC The number of goals scored for each team should be determined by the available event data.<br>
# MAGIC There are two events related to each goal:
# MAGIC
# MAGIC - One event for the player that scored the goal. This includes possible own goals.
# MAGIC - One event for the goalkeeper that tried to stop the goal.
# MAGIC
# MAGIC You need to choose which types of events you are counting.<br>
# MAGIC If you count both of the event types mentioned above, you will get double the amount of actual goals.

# COMMAND ----------

matchInfo: DataFrame = eventDF.select(["matchId", "competition", "season", "homeTeam", "awayTeam", "tags", "eventTeam", "event"])

matchDF = matchInfo.where((f.col("event") == "Shot") | (f.col("event") == "Free Kick") | (f.col("event") == "Others on the ball") | (f.col("event") == "Pass"))

is_goal_and_accurate = (
    f.array_contains(f.col("tags"), "Goal") &
    f.array_contains(f.col("tags"), "Accurate")
)
is_own_goal = f.array_contains(f.col("tags"), "Own goal")

matchDF = matchDF.groupBy("matchId").agg(
    f.first("competition").alias("competition"),
    f.first("season").alias("season"),
    f.first("homeTeam").alias("homeTeam"),
    f.first("awayTeam").alias("awayTeam"),
    
    # Count accurate goals for the home team and own goals triggered by the away team
    f.sum(
        f.when((is_goal_and_accurate & (f.col("eventTeam") == f.col("homeTeam"))) | (is_own_goal & (f.col("eventTeam") == f.col("awayTeam"))), 1)
        .otherwise(0)
    ).alias("homeTeamGoals"),
    f.sum(
        f.when((is_goal_and_accurate & (f.col("eventTeam") == f.col("awayTeam"))) | (is_own_goal & (f.col("eventTeam") == f.col("homeTeam"))), 1)
        .otherwise(0)
    ).alias("awayTeamGoals")
)


# Test 

# goalDF = eventDF.filter(
#     (f.array_contains(f.col("tags"), "Goal") & f.array_contains(f.col("tags"), "Accurate")) | 
#     f.array_contains(f.col("tags"), "Own goal")
# ).orderBy("matchId")

# totalMatch :int = eventDF.select("matchId").distinct().count()
# totalMatchGoal :int = goalDF.select("matchId").distinct().count()
# totalGoals: int = matchDF.agg(
#     (f.sum("homeTeamGoals") + f.sum("awayTeamGoals"))
# ).collect()[0][0]

# maxGoals: int = matchDF.agg(
#     f.max(f.col("homeTeamGoals") + f.col("awayTeamGoals"))
# ).collect()[0][0]


# print(f"Total number of matches: {totalMatch}")
# print(f"Matches without any goals: {totalMatch - totalMatchGoal}")
# print(f"Most goals in total in a single game: {maxGoals}")
# print(f"Total amount of goals: {totalGoals}")


# newDF = matchDF.where(
#     (f.col('matchId') == 2499806) |
#     (f.col('matchId') == 2499920) |
#     (f.col('matchId') == 2500056) |
#     (f.col('matchId') == 2500894) |
#     (f.col('matchId') == 2516792) |
#     (f.col('matchId') == 2516861) |
#     (f.col('matchId') == 2565711) |
#     (f.col('matchId') == 2576132)
# )

# newDF.show()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 4 - Calculate team points in a season
# MAGIC
# MAGIC Create a season data frame that uses the match data frame from the basic task 3 and contains aggregated seasonal results and statistics for all the teams in all leagues. While the used dataset only includes data from a single season for each league, the code should be written such that it would work even if the data would include matches from multiple seasons for each league.
# MAGIC
# MAGIC ###### Game result determination
# MAGIC
# MAGIC - Team wins the match if they score more goals than their opponent.
# MAGIC - The match is considered a draw if both teams score equal amount of goals.
# MAGIC - Team loses the match if they score fewer goals than their opponent.
# MAGIC
# MAGIC ###### Match point determination
# MAGIC
# MAGIC - The winning team gains 3 points from the match.
# MAGIC - Both teams gain 1 point from a drawn match.
# MAGIC - The losing team does not gain any points from the match.
# MAGIC
# MAGIC The resulting data frame should contain one row for each team per league and season. It should include the following columns:
# MAGIC
# MAGIC | column name    | column type | description |
# MAGIC | -------------- | ----------- | ----------- |
# MAGIC | competition    | string      | The name of the competition |
# MAGIC | season         | string      | The season |
# MAGIC | team           | string      | The name of the team |
# MAGIC | games          | integer     | The number of games the team played in the given season |
# MAGIC | wins           | integer     | The number of wins the team had in the given season |
# MAGIC | draws          | integer     | The number of draws the team had in the given season |
# MAGIC | losses         | integer     | The number of losses the team had in the given season |
# MAGIC | goalsScored    | integer     | The total number of goals the team scored in the given season |
# MAGIC | goalsConceded  | integer     | The total number of goals scored against the team in the given season |
# MAGIC | points         | integer     | The total number of points gained by the team in the given season |

# COMMAND ----------

homeStatsDF: DataFrame = matchDF.select(
    "competition",
    "season",
    f.col("homeTeam").alias("team"),
    f.col("homeTeamGoals").alias("goalsScored"),
    f.col("awayTeamGoals").alias("goalsConceded"),
    
    # Calculate wins, draws, losses, and points in a single step
    f.when(f.col("goalsScored") > f.col("goalsConceded"), 1).otherwise(0).alias("wins"),
    f.when(f.col("goalsScored") == f.col("goalsConceded"), 1).otherwise(0).alias("draws"),
    f.when(f.col("goalsScored") < f.col("goalsConceded"), 1).otherwise(0).alias("losses"),
    
    # Calculate points and games in a single step
    (
        f.col("wins") * 3 + f.col("draws")
    ).alias("points"),
    
    # Constant 1 for games column
    f.lit(1).alias("games")
)   


# Process away team statistics
awayStatsDF: DataFrame = matchDF.select(
    "competition",
    "season",
    f.col("awayTeam").alias("team"),
    # Calculate goalsScored and goalsConceded in one go
    f.col("awayTeamGoals").alias("goalsScored"),
    f.col("homeTeamGoals").alias("goalsConceded"),
    
    # Calculate wins, draws, losses, and points in a single step
    f.when(f.col("goalsScored") > f.col("goalsConceded"), 1).otherwise(0).alias("wins"),
    f.when(f.col("goalsScored") == f.col("goalsConceded"), 1).otherwise(0).alias("draws"),
    f.when(f.col("goalsScored") < f.col("goalsConceded"), 1).otherwise(0).alias("losses"),
    
    # Calculate points and games in a single step
    (
        f.col("wins") * 3 + f.col("draws")
    ).alias("points"),
    
    # Constant 1 for games column
    f.lit(1).alias("games")
)
    

# Aggregate statistics by competition, season, and team
seasonDF = homeStatsDF.union(awayStatsDF) \
    .groupBy("competition", "season", "team") \
    .agg(
        f.sum("games").alias("games"),
        f.sum("wins").alias("wins"),
        f.sum("draws").alias("draws"),
        f.sum("losses").alias("losses"),
        f.sum("goalsScored").alias("goalsScored"),
        f.sum("goalsConceded").alias("goalsConceded"),
        f.sum("points").alias("points")
    )

# Test

# print(f"Total number of rows: {seasonDF.count()}")
# print(f"Teams with more than 70 points in a season: {seasonDF.where(f.col('points') > 70).count()}")
# print(f"Lowest amount points in a season: {seasonDF.orderBy(f.col('points').asc()).limit(1).select(f.col('points')).collect()[0][0]}")
# print(f"Total amount of points: {seasonDF.agg(f.sum('points').alias('total_points')).collect()[0]['total_points']}")
# print(f"Total amount of goals scored: {seasonDF.agg(f.sum('goalsScored').alias('goalsScored')).collect()[0]['goalsScored']}")
# print(f"Total amount of goals conceded: {seasonDF.agg(f.sum('goalsConceded').alias('goalsConceded')).collect()[0]['goalsConceded']}")

# seasonDF.where((f.col("team") == "Lille") | (f.col("team") == "Getafe") | (f.col("team") == "Torino") | (f.col("team") == "Arsenal") | (f.col("team") == "Schalke 04") | (f.col("team") == "Burnley")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 5 - English Premier League table
# MAGIC
# MAGIC Using the season data frame from basic task 4 calculate the final league table for `English Premier League` in season `2017-2018`.
# MAGIC
# MAGIC The result should be given as data frame which is ordered by the team's classification for the season.
# MAGIC
# MAGIC A team is classified higher than the other team if one of the following is true:
# MAGIC
# MAGIC - The team has a higher number of total points than the other team
# MAGIC - The team has an equal number of points, but have a better goal difference than the other team
# MAGIC - The team has an equal number of points and goal difference, but have more goals scored in total than the other team
# MAGIC
# MAGIC Goal difference is the difference between the number of goals scored for and against the team.
# MAGIC
# MAGIC The resulting data frame should contain one row for each team.<br>
# MAGIC It should include the following columns (several columns renamed trying to match the [league table in Wikipedia](https://en.wikipedia.org/wiki/2017%E2%80%9318_Premier_League#League_table)):
# MAGIC
# MAGIC | column name | column type | description |
# MAGIC | ----------- | ----------- | ----------- |
# MAGIC | Pos         | integer     | The classification of the team |
# MAGIC | Team        | string      | The name of the team |
# MAGIC | Pld         | integer     | The number of games played |
# MAGIC | W           | integer     | The number of wins |
# MAGIC | D           | integer     | The number of draws |
# MAGIC | L           | integer     | The number of losses |
# MAGIC | GF          | integer     | The total number of goals scored by the team |
# MAGIC | GA          | integer     | The total number of goals scored against the team |
# MAGIC | GD          | string      | The goal difference |
# MAGIC | Pts         | integer     | The total number of points gained by the team |
# MAGIC
# MAGIC The goal difference should be given as a string with an added `+` at the beginning if the difference is positive, similarly to the table in the linked Wikipedia article.

# COMMAND ----------

# Define window spec for ranking based on points, GD, and goals scored
windowSpec = Window.orderBy(f.desc("points"), f.desc("GD_numeric"), f.desc("goalsScored"))

# Optimized version
englandDF: DataFrame = seasonDF \
    .filter((f.col("competition") == "English Premier League") & (f.col("season") == "2017-2018")) \
    .withColumn("GD_numeric", f.col("goalsScored") - f.col("goalsConceded")) \
    .select(
        f.row_number().over(windowSpec).alias("Pos"),  # Apply window spec here
        f.col("team").alias("Team"),
        f.col("games").alias("Pld"),
        f.col("wins").alias("W"),
        f.col("draws").alias("D"),
        f.col("losses").alias("L"),
        f.col("goalsScored").alias("GF"),
        f.col("goalsConceded").alias("GA"),
        f.when(f.col("GD_numeric") >= 0, f.concat(f.lit("+"), f.col("GD_numeric")))
          .otherwise(f.col("GD_numeric")).alias("GD"),  # Use GD_numeric to generate GD column
        f.col("points").alias("Pts")
    )
   
print("English Premier League table for season 2017-2018")
englandDF.show(20, False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic task 6: Calculate the number of passes
# MAGIC
# MAGIC This task involves going back to the event data frame and counting the number of passes each team made in each match. A pass is considered successful if it is marked as `Accurate`.
# MAGIC
# MAGIC Using the event data frame from basic task 2, calculate the total number of passes as well as the total number of successful passes for each team in each match.<br>
# MAGIC The resulting data frame should contain one row for each team in each match, i.e., two rows for each match. It should include the following columns:
# MAGIC
# MAGIC | column name | column type | description |
# MAGIC | ----------- | ----------- | ----------- |
# MAGIC | matchId     | integer     | A unique id for the match |
# MAGIC | competition | string      | The name of the competition |
# MAGIC | season      | string      | The season |
# MAGIC | team        | string      | The name of the team |
# MAGIC | totalPasses | integer     | The total number of passes the team attempted in the match |
# MAGIC | successfulPasses | integer | The total number of successful passes made by the team in the match |
# MAGIC
# MAGIC You can assume that each team had at least one pass attempt in each match they played.

# COMMAND ----------

# Filter pass events
passEventsDF: DataFrame = eventDF.filter(f.col("event") == "Pass").select("matchId", "competition", "season", "tags", "eventTeam")

# Count total and successful passes for each team in each match
matchPassDF: DataFrame = passEventsDF \
                            .groupBy("matchId", "eventTeam", "competition", "season") \
                            .agg(
                                f.sum(f.when(f.array_contains(f.col("tags"), "Accurate"), 1).otherwise(0)).alias("successfulPasses"),
                                f.count("*").alias("totalPasses")) \
                            .withColumnRenamed("eventTeam", "team")
# Test  
# team_match_pairs_700 = matchPassDF.where(f.col('totalPasses') > 700)
# team_match_pairs_700_count = team_match_pairs_700.count()

# team_match_pairs_600_successful = matchPassDF.where(f.col('successfulPasses') > 600)
# team_match_pairs_600_successful_count = team_match_pairs_600_successful.count()


# print(f"Total number of rows: {matchPassDF.count()}")
# print(f"Team-match pairs with more than 700 total passes: {team_match_pairs_700_count}")
# print(f"Team-match pairs with more than 600 successful passes: {team_match_pairs_600_successful_count}")

# matchPassDF.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 7: Teams with the worst passes
# MAGIC
# MAGIC Using the match pass data frame from basic task 6 find the teams with the lowest average ratio for successful passes over the season `2017-2018` for each league.
# MAGIC
# MAGIC The ratio for successful passes over a single match is the number of successful passes divided by the number of total passes.<br>
# MAGIC The average ratio over the season is the average of the single match ratios.
# MAGIC
# MAGIC Give the result as a data frame that has one row for each league-team pair with the following columns:
# MAGIC
# MAGIC | column name | column type | description |
# MAGIC | ----------- | ----------- | ----------- |
# MAGIC | competition | string      | The name of the competition |
# MAGIC | team        | string      | The name of the team |
# MAGIC | passSuccessRatio | double | The average ratio for successful passes over the season given as percentages rounded to two decimals |
# MAGIC
# MAGIC Order the data frame so that the team with the lowest ratio for passes is given first.

# COMMAND ----------

avgPassSuccessSeason: DataFrame = matchPassDF \
          .where(f.col("season") == "2017-2018") \
          .withColumn("avgPassSuccess", (f.col("successfulPasses") / f.col("totalPasses")) * 100)

avgPassSuccessSeason: DataFrame = avgPassSuccessSeason \
          .groupBy("competition", "team") \
          .agg(f.round(f.avg("avgPassSuccess"), 2).alias("passSuccessRatio")) 

minPassSuccessRatioDF: DataFrame = avgPassSuccessSeason \
          .groupBy("competition") \
          .agg(f.min("passSuccessRatio").alias("minPassSuccessRatio")) 


lowestPassSuccessRatioDF: DataFrame = avgPassSuccessSeason.alias("Season") \
          .join(f.broadcast(minPassSuccessRatioDF).alias("min_ratio"), 
                (f.col("Season.passSuccessRatio") == f.col("min_ratio.minPassSuccessRatio")) & 
                (f.col("Season.competition") == f.col("min_ratio.competition")), 
                "inner") \
          .select(f.col("Season.competition"), f.col("Season.team"), f.col("Season.passSuccessRatio")) \
          .orderBy(f.col("passSuccessRatio").asc())

print("The teams with the lowest ratios for successful passes for each league in season 2017-2018:")
lowestPassSuccessRatioDF.show(5, False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic task 8: The best teams
# MAGIC
# MAGIC For this task the best teams are determined by having the highest point average per match.
# MAGIC
# MAGIC Using the data frames created in the previous tasks find the two best teams from each league in season `2017-2018` with their full statistics.
# MAGIC
# MAGIC Give the result as a data frame with the following columns:
# MAGIC
# MAGIC | column name | column type | description |
# MAGIC | ----------- | ----------- | ----------- |
# MAGIC | Team        | string      | The name of the team |
# MAGIC | League      | string      | The name of the league |
# MAGIC | Pos         | integer     | The classification of the team within their league |
# MAGIC | Pld         | integer     | The number of games played |
# MAGIC | W           | integer     | The number of wins |
# MAGIC | D           | integer     | The number of draws |
# MAGIC | L           | integer     | The number of losses |
# MAGIC | GF          | integer     | The total number of goals scored by the team |
# MAGIC | GA          | integer     | The total number of goals scored against the team |
# MAGIC | GD          | string      | The goal difference |
# MAGIC | Pts         | integer     | The total number of points gained by the team |
# MAGIC | Avg         | double      | The average points per match gained by the team |
# MAGIC | PassRatio   | double      | The average ratio for successful passes over the season given as percentages rounded to two decimals |
# MAGIC
# MAGIC Order the data frame so that the team with the highest point average per match is given first.

# COMMAND ----------

# Create the league standings dataframe for the 2017-2018 season
leagueStandingsDF: DataFrame = seasonDF \
    .filter((f.col("season") == "2017-2018")) \
    .withColumn("GD_numeric", f.col("goalsScored") - f.col("goalsConceded")) \
    .select(
        f.row_number().over(Window.partitionBy("competition").orderBy(f.desc("points"), f.desc("GD_numeric"), f.desc("goalsScored"))).alias("Pos"),
        f.col("competition"), 
        f.col("team").alias("Team"),
        f.col("games").alias("Pld"),
        f.col("wins").alias("W"),
        f.col("draws").alias("D"),
        f.col("losses").alias("L"),
        f.col("goalsScored").alias("GF"),
        f.col("goalsConceded").alias("GA"),
        f.when(f.col("GD_numeric") >= 0, f.concat(f.lit("+"), f.col("GD_numeric")))
          .otherwise(f.col("GD_numeric")).alias("GD"),  # Use GD_numeric to generate GD column
        f.col("points").alias("Pts"), 
        f.round(f.col("points") / f.col("games"), 2).alias("Avg")
    ) \
    .where((f.col("Pos") == 1) | (f.col("Pos") == 2)) 

# Join with avgPassSuccessSeason to get PassRatio
bestDF: DataFrame = f.broadcast(leagueStandingsDF).alias("standDF") \
    .join(avgPassSuccessSeason, ["Team"], "left") \
    .select(
        "Team", 
        f.col("standDF.competition"), 
        "Pos", 
        "Pld", 
        "W", 
        "D", 
        "L", 
        "GF", 
        "GA", 
        "GD", 
        "Pts", 
        "Avg", 
        f.col("passSuccessRatio").alias("PassRatio")  
    ) \
    .orderBy(f.col("Avg").desc())

print("The top 2 teams for each league in season 2017-2018")
bestDF.show(10, False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Basic Task 9: General information
# MAGIC
# MAGIC Answer **briefly** to the following questions.
# MAGIC
# MAGIC Remember that using AI and collaborating with other students outside your group is allowed as long as the usage and collaboration is documented.<br>
# MAGIC However, every member of the group should have some contribution to the assignment work.
# MAGIC
# MAGIC - Who were your group members and their contributions to the work?
# MAGIC     - Our group consists of three members: Anh Chu (anh.chu@tuni.fi), Hieu Hoang (hieu.hoang@tuni.fi), and Hai Chu(hai.m.chu@tuni.fi). We divided the workload equally among us. For the basic tasks, Anh Chu completed tasks 1–3, Hieu Hoang handled tasks 4–6, and Hai Chu worked on tasks 7–9. For the advanced tasks, each of us took one task: Hieu Hoang completed task 1, Hai Chu worked on task 2, and Anh Chu handled task 4.
# MAGIC     
# MAGIC - Did you use AI tools while doing the assignment?
# MAGIC     - Yes, we used ChatGPT to clarify syntax and explore certain methods while completing the assignment. 
# MAGIC
# MAGIC - Did you work with students outside your assignment group?
# MAGIC     - No, we didn't

# COMMAND ----------

# MAGIC %md
# MAGIC ???

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced tasks
# MAGIC
# MAGIC The implementation of the basic tasks is compulsory for every group.
# MAGIC
# MAGIC Doing the following advanced tasks you can gain course points which can help in getting a better grade from the course.<br>
# MAGIC Partial solutions can give partial points.
# MAGIC
# MAGIC The advanced task 1 will be considered in the grading for every group based on their solutions for the basic tasks.
# MAGIC
# MAGIC The advanced tasks 2, 3, and 4 are separate tasks. The solutions used in these other advanced tasks do not affect the grading of advanced task 1. Instead, a good use of optimized methods can positively influence the grading of each specific task, while very non-optimized solutions can have a negative effect on the task grade.
# MAGIC
# MAGIC While you can attempt all three tasks (advanced tasks 2-4), only two of them will be graded and contribute towards the course grade.<br>
# MAGIC Mark in the following cell which tasks you want to be graded and which should be ignored.

# COMMAND ----------

# MAGIC %md
# MAGIC ##### If you did the advanced tasks 2-4, mark here which of the two should be considered in grading:
# MAGIC
# MAGIC - Advanced task 2 should be graded: yes
# MAGIC - Advanced task 3 should be graded: no
# MAGIC - Advanced task 4 should be graded: yes

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 1 - Optimized and correct solutions to the basic tasks (2 points)
# MAGIC
# MAGIC Use the tools Spark offers effectively and avoid unnecessary operations in the code for the basic tasks.
# MAGIC
# MAGIC A couple of things to consider (**not** even close to a complete list):
# MAGIC
# MAGIC - Consider using explicit schemas when dealing with CSV data sources.
# MAGIC - Consider only including those columns from a data source that are actually needed.
# MAGIC - Filter unnecessary rows whenever possible to get smaller datasets.
# MAGIC - Avoid collect or similar expensive operations for large datasets.
# MAGIC - Consider using explicit caching if some data frame is used repeatedly.
# MAGIC - Avoid unnecessary shuffling (for example sorting) operations.
# MAGIC - Avoid unnecessary actions (count, etc.) that are not needed for the task.
# MAGIC
# MAGIC In addition to the effectiveness of your solutions, the correctness of the solution logic will be taken into account when determining the grade for this advanced task 1.
# MAGIC "A close enough" solution with some logic fails might be enough to have an accepted group assignment, but those failings might lower the score for this task.
# MAGIC
# MAGIC It is okay to have your own test code that would fall into category of "ineffective usage" or "unnecessary operations" while doing the assignment tasks. However, for the final Moodle submission you should comment out or delete such code (and test that you have not broken anything when doing the final modifications).
# MAGIC
# MAGIC Note, that you should not do the basic tasks again for this additional task, but instead modify your basic task code with more efficient versions.
# MAGIC
# MAGIC You can create a text cell below this one and describe what optimizations you have done. This might help the grader to better recognize how skilled your work with the basic tasks has been.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Key optimization 
# MAGIC **Task 1:** 
# MAGIC - Define explicit schema for dataset -> avoid the overhead of inferring types and make the code more robust and faster
# MAGIC - Selecting only the necessary columns at the very beginning
# MAGIC - Instead of using .collect() in "bestNAPublisher = bestPublisherDF.select("publisher").collect()[0][0]", use .first(). That is because .first() retrieves only the first row and fetches a single result efficiently without transferring all the data to the driver. .collect() brings all rows of the DataFrame to the driver. Even if you need just one value, Spark collects all results into a list and only then accesses the first element -> slower and memory-intensive.
# MAGIC
# MAGIC **Task 3:** 
# MAGIC - So for second task, we try to keep as few columns as possible. And we intend to use array_contain method in this task. This method is pretty expensive so we need to filter data to as small as possible. Although we can use right way the logic without using the "event" column, we use it here to filter out much data so that array_contain function need not to loop through many. 
# MAGIC - In the agg(), we can combine .when() into one instead of two for own goal and goal. As each time being used,.when() will scan the whole data once so we want to minimize the time scanning this large data. 
# MAGIC - Apart from this, we also try another way that is we create a smaller dataframe of some needed columns to do aggregation so that it doesn't need to hold useless data. After doing aggregation,we will join this smaller dataframe by f.broadcast() with the larger original. But this seems to work effectively with really large dataset. In this task, as I see, our way is more effective.
# MAGIC
# MAGIC **Task 4:** 
# MAGIC - Avoid using .withColumn() as if we use this, it will create a separate execution plan for each one called, adding to performance burden. Instead, we can use directly select() as it will directly create the desired columns in DF.
# MAGIC
# MAGIC
# MAGIC **Other tasks:**
# MAGIC
# MAGIC - We will include only needed columns right after loading data. We avoid unnecessary shuffling (.orderBy()) with Dataframe not intended for output. 
# MAGIC - We use .broadcast() in join operation. This will optimize for small datasets as it avoid shuffling and just broadcast the smaller DF to all workers
# MAGIC - We also consider using explicit caching but as we see, there is not any dataframe that is used repeatedly many times. if a dataframe is used only once or twice, caching might not provide significant benefits and could even use more memory than necessary. So we decided not to use cache here. 
# MAGIC - Also, we consider using salted technique to avoid data skewness and .repartition(). But it seems ineffective because the data is already balanced and optimized as it is already distributed uniformly. And our data just involves some simple operation. 
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 2 - Further tasks with football data (2 points)
# MAGIC
# MAGIC This advanced task continues with football event data from the basic tasks. In addition, there are two further related datasets that are used in this task.
# MAGIC
# MAGIC A Parquet file at folder `assignment/football/matches.parquet` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) contains information about which players were involved on each match including information on the substitutions made during the match.
# MAGIC
# MAGIC Another Parquet file at folder `assignment/football/players.parquet` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) contains information about the player names, default roles when playing, and their birth areas.
# MAGIC
# MAGIC #### Columns in the additional data
# MAGIC
# MAGIC The match dataset (`assignment/football/matches.parquet`) has one row for each match and each row has the following columns:
# MAGIC
# MAGIC | column name  | column type | description |
# MAGIC | ------------ | ----------- | ----------- |
# MAGIC | matchId      | integer     | A unique id for the match |
# MAGIC | competition  | string      | The name of the league |
# MAGIC | season       | string      | The season the match was played |
# MAGIC | roundId      | integer     | A unique id for the round in the competition |
# MAGIC | gameWeek     | integer     | The gameWeek of the match |
# MAGIC | date         | date        | The date the match was played |
# MAGIC | status       | string      | The status of the match, `Played` if the match has been played |
# MAGIC | homeTeamData | struct      | The home team data, see the table below for the attributes in the struct |
# MAGIC | awayTeamData | struct      | The away team data, see the table below for the attributes in the struct |
# MAGIC | referees     | struct      | The referees for the match |
# MAGIC
# MAGIC Both team data columns have the following inner structure:
# MAGIC
# MAGIC | column name  | column type | description |
# MAGIC | ------------ | ----------- | ----------- |
# MAGIC | team         | string      | The name of the team |
# MAGIC | coachId      | integer     | A unique id for the coach of the team |
# MAGIC | lineup       | array of integers | A list of the player ids who start the match on the field for the team |
# MAGIC | bench        | array of integers | A list of the player ids who start the match on the bench, i.e., the reserve players for the team |
# MAGIC | substitution1 | struct     | The first substitution the team made in the match, see the table below for the attributes in the struct |
# MAGIC | substitution2 | struct     | The second substitution the team made in the match, see the table below for the attributes in the struct |
# MAGIC | substitution3 | struct     | The third substitution the team made in the match, see the table below for the attributes in the struct |
# MAGIC
# MAGIC Each substitution structs have the following inner structure:
# MAGIC | column name  | column type | description |
# MAGIC | ------------ | ----------- | ----------- |
# MAGIC | playerIn     | integer     | The id for the player who was substituted from the bench into the field, i.e., this player started playing after this substitution |
# MAGIC | playerOut    | integer     | The id for the player who was substituted from the field to the bench, i.e., this player stopped playing after this substitution |
# MAGIC | minute       | integer     | The minute from the start of the match the substitution was made.<br>Values of 45 or less indicate that the substitution was made in the first half of the match,<br>and values larger than 45 indicate that the substitution was made on the second half of the match. |
# MAGIC
# MAGIC The player dataset (`assignment/football/players.parquet`) has the following columns:
# MAGIC
# MAGIC | column name  | column type | description |
# MAGIC | ------------ | ----------- | ----------- |
# MAGIC | playerId     | integer     | A unique id for the player |
# MAGIC | firstName    | string      | The first name of the player |
# MAGIC | lastName     | string      | The last name of the player |
# MAGIC | birthArea    | string      | The birth area (nation or similar) of the player |
# MAGIC | role         | string      | The main role of the player, either `Goalkeeper`, `Defender`, `Midfielder`, or `Forward` |
# MAGIC | foot         | string      | The stronger foot of the player |
# MAGIC
# MAGIC #### Background information
# MAGIC
# MAGIC In a football match both teams have 11 players on the playing field or pitch at the start of the match. Each team also have some number of reserve players on the bench at the start of the match. The teams can make up to three substitution during the match where they switch one of the players on the field to a reserve player. (Currently, more substitutions are allowed, but at the time when the data is from, three substitutions were the maximum.) Any player starting the match as a reserve and who is not substituted to the field during the match does not play any minutes and are not considered involved in the match.
# MAGIC
# MAGIC For this task the length of each match should be estimated with the following procedure:
# MAGIC
# MAGIC - Only the additional time added to the second half of the match should be considered. I.e., the length of the first half is always considered to be 45 minutes.
# MAGIC - The length of the second half is to be considered as the last event of the half rounded upwards towards the nearest minute.
# MAGIC     - I.e., if the last event of the second half happens at 2845 seconds (=47.4 minutes) from the start of the half, the length of the half should be considered as 48 minutes. And thus, the full length of the entire match as 93 minutes.
# MAGIC
# MAGIC A personal plus-minus statistics for each player can be calculated using the following information:
# MAGIC
# MAGIC - If a goal was scored by the player's team when the player was on the field, `add 1`
# MAGIC - If a goal was scored by the opponent's team when the player was on the field, `subtract 1`
# MAGIC - If a goal was scored when the player was a reserve on the bench, `no change`
# MAGIC - For any event that is not a goal, or is in a match that the player was not involved in, `no change`
# MAGIC - Any substitutions is considered to be done at the start of the given minute.
# MAGIC     - I.e., if the player is substituted from the bench to the field at minute 80 (minute 35 on the second half), they were considered to be on the pitch from second 2100.0 on the 2nd half of the match.
# MAGIC - If a goal was scored in the additional time of the first half of the match, i.e., the goal event period is `1H` and event time is larger than 2700 seconds, some extra considerations should be taken into account:
# MAGIC     - If a player is substituted into the field at the beginning of the second half, `no change`
# MAGIC     - If a player is substituted off the field at the beginning of the second half, either `add 1` or `subtract 1` depending on team that scored the goal
# MAGIC     - Any player who is substituted into the field at minute 45 or later is only playing on the second half of the match.
# MAGIC     - Any player who is substituted off the field at minute 45 or later is considered to be playing the entire first half including the additional time.
# MAGIC
# MAGIC ### Tasks
# MAGIC
# MAGIC The target of the task is to use the football event data and the additional datasets to determine the following:
# MAGIC
# MAGIC - The players with the most total minutes played in season 2017-2018 for each player role
# MAGIC     - I.e., the player in Goalkeeper role who has played the longest time across all included leagues. And the same for the other player roles (Defender, Midfielder, and Forward)
# MAGIC     - Give the result as a data frame that has the following columns:
# MAGIC         - `role`: the player role
# MAGIC         - `player`: the full name of the player, i.e., the first name combined with the last name
# MAGIC         - `birthArea`: the birth area of the player
# MAGIC         - `minutes`: the total minutes the player played during season 2017-2018
# MAGIC - The players with higher than `+65` for the total plus-minus statistics in season 2017-2018
# MAGIC     - Give the result as a data frame that has the following columns:
# MAGIC         - `player`: the full name of the player, i.e., the first name combined with the last name
# MAGIC         - `birthArea`: the birth area of the player
# MAGIC         - `role`: the player role
# MAGIC         - `plusMinus`: the total plus-minus statistics for the player during season 2017-2018
# MAGIC
# MAGIC It is advisable to work towards the target results using several intermediate steps.

# COMMAND ----------

# Step 1: Filter events for 2H and calculate match length
# Using eventDF from task 2 basic
EventH2: DataFrame = eventDF \
                      .where(f.col("eventPeriod") == "2H") \
                      .select(["matchID", "eventTime"])

TimeMatchDF: DataFrame = EventH2 \
                      .withColumn("matchLength", f.ceil(f.col("eventTime") / 60) + 45) \
                      .groupBy("matchID") \
                      .agg(f.max(f.col("matchLength")).alias("matchLength"))


# Step 2: Load matches and extract substitutions
match_parquet = "abfss://shared@tunics320f2024gen2.dfs.core.windows.net/assignment/football/matches.parquet"
match_DF: DataFrame = spark.read.parquet(match_parquet) \
                      .where((f.col("status") == "Played") & (f.col("season") == "2017-2018")) \
                      .select("matchId", "homeTeamData", "awayTeamData") \
                      .cache()

# Extract substitution data
substitutions_home = (
    match_DF
        .select(
            "matchId", 
            f.col("homeTeamData.team").alias("team"), 
            f.explode(f.array(
                "homeTeamData.substitution1", "homeTeamData.substitution2", "homeTeamData.substitution3"
            )).alias("substitution")
    )
        .select(
            "matchId", 
            "team", 
            f.col("substitution.playerIn").alias("playerInId"),
            f.col("substitution.playerOut").alias("playerOutId"),
            f.col("substitution.minute").alias("startMinute")
    )
        .filter(f.col("substitution.playerIn").isNotNull())
)
substitutions_away = (
    match_DF
        .select(
            "matchId", 
            f.col("awayTeamData.team").alias("team"), 
            f.explode(f.array(
                "awayTeamData.substitution1", "awayTeamData.substitution2", "awayTeamData.substitution3"
            )).alias("substitution")
        )
        .select(
            "matchId", 
            "team", 
            f.col("substitution.playerIn").alias("playerInId"),
            f.col("substitution.playerOut").alias("playerOutId"),
            f.col("substitution.minute").alias("startMinute")
        )
        .filter(f.col("substitution.playerIn").isNotNull())
    )
substitutions: DataFrame = substitutions_home.union(substitutions_away)


# Extract bench players 
bench_players = (
    match_DF.select(f.col("matchId"),
                    f.col("homeTeamData.team").alias("team"),
                    f.explode(f.col("homeTeamData.bench")).alias("playerId"))
    .union(
        match_DF.select(f.col("matchId"),
                        f.col("awayTeamData.team").alias("team"),
                        f.explode(f.col("awayTeamData.bench")).alias("playerId"))
    )
)

# Exclude bench players who were substituted in and add information needed
bench_players = bench_players \
            .join(
                substitutions.select("matchId", f.col("playerInId").alias("playerId")),
                on=["matchId", "playerId"],
                how="leftanti"  # Exclude players who appear in substitutions as playerInId
            ) \
            .select(
                "matchId", 
                "team",
                f.col("playerId"),
                f.lit(None).cast(IntegerType()).alias("startMinute"),
                f.lit(None).cast(IntegerType()).alias("endMinute"),
                f.lit(0).alias("minutes"))

# Extract lineup data
lineup_players = (
    match_DF.select(f.col("matchId"),
                    f.explode(f.col("homeTeamData.lineup")).alias("playerId"),
                    f.col("homeTeamData.team").alias("team"))
    .union(
        match_DF.select(f.col("matchId"),
                        f.explode(f.col("awayTeamData.lineup")).alias("playerId"),
                        f.col("awayTeamData.team").alias("team"))
        )
            .withColumn("startMinute", f.lit(0))
)

matchDF.unpersist()


# Combine lineups with substitutions and match length
combined_players = (
    lineup_players
    .union(substitutions.select("matchId", f.col("playerInId").alias("playerId"), "team", "startMinute"))
    .join(TimeMatchDF, "matchId", "left")
    .withColumnRenamed("matchLength", "endMinute")
)

# Update end time for substituted-out players
combined_players = (combined_players.alias("all") 
    .join(
        substitutions.alias("sub"),
        (f.col("all.matchId") == f.col("sub.matchId")) & (f.col("all.playerId") == f.col("sub.playerOutId")),
        "left"
    )
    .select(
        "all.matchId",
        "all.team", 
        "all.playerId", 
        "all.startMinute", 
        (f.coalesce(f.col("sub.startMinute"), f.col("all.endMinute")).alias("endMinute"))
        )
)

# Calculate minutes per match per player and combine with bench players who did not get any minute
TimePlayDF = (
    combined_players
    .select("*", (f.col("endMinute") - f.col("startMinute")).alias("minutes"))
    .union(bench_players)
)

TotalTime: DataFrame = (TimePlayDF
                .groupBy("playerId")
                .agg(f.sum("minutes").alias("minutes"))
)

player_parquet = "abfss://shared@tunics320f2024gen2.dfs.core.windows.net/assignment/football/players.parquet"
# Step 6: Load player data and join with minutes
player_DF = spark.read.parquet(player_parquet).select(
    "playerId", f.concat_ws(" ", "firstName", "lastName").alias("player"),
    "birthArea", "role"
)

# Find players with max minutes per role
mostMinute_DF = (
    TotalTime.join(player_DF, "playerId", "inner")
    .select("role", "player", "birthArea", "minutes")
)

window_spec = Window.partitionBy("role")
mostMinute_DF = mostMinute_DF.withColumn("max_minutes", f.max("minutes").over(window_spec))
mostMinute_DF = mostMinute_DF.filter(f.col("minutes") == f.col("max_minutes")).drop("max_minutes")

# Display result
mostMinute_DF.orderBy(f.col("minutes").desc()).show()


# COMMAND ----------

# Filter relevant events (Shots, Free Kicks, Others on the ball, Passes) that are goals or own goals
GoalDF: DataFrame = eventDF \
    .where(
        (f.col("event").isin("Shot", "Free Kick", "Others on the ball", "Pass")) &
        ((is_goal_and_accurate) | (is_own_goal))       #Using condition from task 3 basic
    ) \
    .select(
        "matchId",
        "eventPeriod",
        # Calculate normal time based on event time and period
        f.when(f.col("eventPeriod") == "1H", f.ceil(f.col("eventTime") / 60))
         .otherwise(f.ceil(f.col("eventTime") / 60) + 45).alias("normalTime"),
        # Calculate extra time for events beyond 45 minutes in the first half
        f.when(
            (f.col("eventPeriod") == "1H") & (f.col("normalTime") > 45),
            f.col("normalTime") - 45
        ).otherwise(0).alias("extraTime"),
        "eventTeam",
        "tags"
    )


# Check if the event occurred during a player's active playtime
event_during_play_time = (
    (f.col("player.startMinute") < f.col("all.normalTime") - f.col("all.extraTime")) &
    (f.col("all.normalTime") - f.col("all.extraTime") <= f.col("player.endMinute"))
)


# Define conditions for positive contributions (goals by the team or own goals against the opposing team)
goal_by_team = (f.col("all.eventTeam") == f.col("team")) & is_goal_and_accurate
own_goal_against_team = (f.col("all.eventTeam") != f.col("team")) & is_own_goal
is_plus = event_during_play_time & (goal_by_team | own_goal_against_team)


# Define conditions for negative contributions (goals against the team or own goals by the team)
goal_against_team = (f.col("all.eventTeam") != f.col("team")) & is_goal_and_accurate
own_goal_by_team = (f.col("all.eventTeam") == f.col("team")) & is_own_goal
is_minus = event_during_play_time & (goal_against_team | own_goal_by_team)


# Calculate plus-minus scores for each player each event in each match
# Using TimePlayDF from 1st section of task 2 advanced 
PlusminusDF = TimePlayDF.alias("player") \
    .join(GoalDF.alias("all"), "matchId", "inner") \
    .select(
        "matchId",
        "team",
        "playerId",
        # Assign +1 for positive contributions and -1 for negative contributions
        f.when(is_plus, 1).otherwise(0).alias("plus"),
        f.when(is_minus, -1).otherwise(0).alias("minus")
    )

# Aggregate the plus and minus scores for each player
PlusminusDF = PlusminusDF.groupBy("playerId").agg(
    f.sum("plus").alias("plus"),
    f.sum("minus").alias("minus")
)

# Get top players with plus-minus scores greater than 65, including their details. Using player_DF from 1st section of task 2 advanced
PlusminusDF = PlusminusDF.select(
    "playerId",
    (f.col("plus") + f.col("minus")).alias("plusMinus")
)

topPlayers: DataFrame = (
    PlusminusDF
    .join(player_DF, "playerId", "inner")
    .select("player", "birthArea", "role",  "plusMinus")
    .where("plusMinus > 65")
    .orderBy(f.col("plusMinus").desc())
    )

print("The players with higher than +65 for the plus-minus statistics in season 2017-2018:")
topPlayers.show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 3 - Image data and pixel colors (2 points)
# MAGIC
# MAGIC This advanced task involves loading in PNG image data and complementing JSON metadata into Spark data structure. And then determining the colors of the pixels in the images, and finding the answers to several color related questions.
# MAGIC
# MAGIC The folder `assignment/openmoji/color` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) contains collection of PNG images from [OpenMoji](https://openmoji.org/) project.
# MAGIC
# MAGIC The JSON Lines formatted file `assignment/openmoji/openmoji.jsonl` contains metadata about the image collection. Only a portion of the images are included as source data for this task, so the metadata file contains also information about images not considered in this task.
# MAGIC
# MAGIC #### Data description and helper functions
# MAGIC
# MAGIC The image data considered in this task can be loaded into a Spark data frame using the `image` format: [https://spark.apache.org/docs/3.5.0/ml-datasource.html](https://spark.apache.org/docs/3.5.0/ml-datasource.html). The resulting data frame contains a single column which includes information about the filename, image size as well as the binary data representing the image itself. The Spark documentation page contains more detailed information about the structure of the column.
# MAGIC
# MAGIC Instead of using the images as source data for machine learning tasks, the binary image data is accessed directly in this task.<br>
# MAGIC You are given two helper functions to help in dealing with the binary data:
# MAGIC
# MAGIC - Function `toPixels` takes in the binary image data and the number channels used to represent each pixel.
# MAGIC     - In the case of the images used in this task, the number of channels match the number bytes used for each pixel.
# MAGIC     - As output the function returns an array of strings where each string is hexadecimal representation of a single pixel in the image.
# MAGIC - Function `toColorName` takes in a single pixel represented as hexadecimal string.
# MAGIC     - As output the function returns a string with the name of the basic color that most closely represents the pixel.
# MAGIC     - The function uses somewhat naive algorithm to determine the name of the color, and does not always give correct results.
# MAGIC     - Many of the pixels in this task have a lot of transparent pixels. Any such pixel is marked as the color `None` by the function.
# MAGIC
# MAGIC With the help of the given functions it is possible to transform the binary image data to an array of color names without using additional libraries or knowing much about image processing.
# MAGIC
# MAGIC The metadata file given in JSON Lines format can be loaded into a Spark data frame using the `json` format: [https://spark.apache.org/docs/3.5.0/sql-data-sources-json.html](https://spark.apache.org/docs/3.5.0/sql-data-sources-json.html). The attributes used in the JSON data are not described here, but are left for you to explore. The original regular JSON formatted file can be found at [https://github.com/hfg-gmuend/openmoji/blob/master/data/openmoji.json](https://github.com/hfg-gmuend/openmoji/blob/master/data/openmoji.json).
# MAGIC
# MAGIC ### Tasks
# MAGIC
# MAGIC The target of the task is to combine the image data with the JSON data, determine the image pixel colors, and the find the answers to the following questions:
# MAGIC
# MAGIC - Which four images have the most colored non-transparent pixels?
# MAGIC - Which five images have the lowest ratio of colored vs. transparent pixels?
# MAGIC - What are the three most common colors in the Finnish flag image (annotation: `flag: Finland`)?
# MAGIC     - And how many percentages of the colored pixels does each color have?
# MAGIC - How many images have their most common three colors as, `Blue`-`Yellow`-`Black`, in that order?
# MAGIC - Which five images have the most red pixels among the image group `activities`?
# MAGIC     - And how many red pixels do each of these images have?
# MAGIC
# MAGIC It might be advisable to test your work-in-progress code with a limited number of images before using the full image set.<br>
# MAGIC You are free to choose your own approach to the task: user defined functions with data frames, RDDs/Datasets, or combination of both.
# MAGIC
# MAGIC Note that the currently the Python helper functions do not exactly match the Scala versions, and thus the answers to the questions might not quite match the given example results in the example output notebook.

# COMMAND ----------

# separates binary image data to an array of hex strings that represent the pixels
# assumes 8-bit representation for each pixel (0x00 - 0xff)
# with `channels` attribute representing how many bytes is used for each pixel
def toPixels(data: bytes, channels: int) -> List[str]:
    return [
        "".join([
            f"{data[index+byte]:02X}"
            for byte in range(0, channels)
        ])
        for index in range(0, len(data), channels)
    ]

# COMMAND ----------

# naive implementation of picking the name of the pixel color based on the input hex representation of the pixel
# only works for OpenCV type CV_8U (mode=24) compatible input
def toColorName(hexString: str) -> str:
    # mapping of RGB values to basic color names
    colors: Dict[Tuple[int, int, int], str] = {
        (0, 0, 0):     "Black",  (0, 0, 128):     "Blue",   (0, 0, 255):     "Blue",
        (0, 128, 0):   "Green",  (0, 128, 128):   "Green",  (0, 128, 255):   "Blue",
        (0, 255, 0):   "Green",  (0, 255, 128):   "Green",  (0, 255, 255):   "Blue",
        (128, 0, 0):   "Red",    (128, 0, 128):   "Purple", (128, 0, 255):   "Purple",
        (128, 128, 0): "Green",  (128, 128, 128): "Gray",   (128, 128, 255): "Purple",
        (128, 255, 0): "Green",  (128, 255, 128): "Green",  (128, 255, 255): "Blue",
        (255, 0, 0):   "Red",    (255, 0, 128):   "Pink",   (255, 0, 255):   "Purple",
        (255, 128, 0): "Orange", (255, 128, 128): "Orange", (255, 128, 255): "Pink",
        (255, 255, 0): "Yellow", (255, 255, 128): "Yellow", (255, 255, 255): "White"
    }

    # helper function to round values of 0-255 to the nearest of 0, 128, or 255
    def roundColorValue(value: int) -> int:
        if value < 85:
            return 0
        if value < 170:
            return 128
        return 255

    validString: bool = re.match(r"[0-9a-fA-F]{8}", hexString) is not None
    if validString:
        # for OpenCV type CV_8U (mode=24) the expected order of bytes is BGRA
        blue: int = roundColorValue(int(hexString[0:2], 16))
        green: int = roundColorValue(int(hexString[2:4], 16))
        red: int = roundColorValue(int(hexString[4:6], 16))
        alpha: int = int(hexString[6:8], 16)

        if alpha < 128:
            return "None"  # any pixel with less than 50% opacity is considered as color "None"
        return colors[(red, green, blue)]

    return "None"  # any input that is not in valid format is considered as color "None"

# COMMAND ----------

# # The annotations for the four images with the most colored non-transparent pixels
# mostColoredPixels: List[str] = ???

# print("The annotations for the four images with the most colored non-transparent pixels:")
# for image in mostColoredPixels:
#     print(f"- {image}")
# print("============================================================")


# # The annotations for the five images having the lowest ratio of colored vs. transparent pixels
# leastColoredPixels: List[str] = ???

# print("The annotations for the five images having the lowest ratio of colored vs. transparent pixels:")
# for image in leastColoredPixels:
#     print(f"- {image}")

# COMMAND ----------

# # The three most common colors in the Finnish flag image:
# finnishFlagColors: List[str] = ???

# # The percentages of the colored pixels for each common color in the Finnish flag image:
# finnishColorShares: List[float] = ???

# print("The colors and their percentage shares in the image for the Finnish flag:")
# for color, share in zip(finnishFlagColors, finnishColorShares):
#     print(f"- color: {color}, share: {share}")
# print("============================================================")


# # The number of images that have their most common three colors as, Blue-Yellow-Black, in that exact order:
# blueYellowBlackCount: int = ???

# print(f"The number of images that have, Blue-Yellow-Black, as the most common colors: {blueYellowBlackCount}")

# COMMAND ----------

# # The annotations for the five images with the most red pixels among the image group activities:
# redImageNames: List[str] = ???

# # The number of red pixels in the five images with the most red pixels among the image group activities:
# redPixelAmounts: List[int] = ???

# print("The annotations and red pixel counts for the five images with the most red pixels among the image group 'activities':")
# for color, pixel_count in zip(redImageNames, redPixelAmounts):
#     print(f"- {color} (red pixels: {pixel_count})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Advanced Task 4 - Machine learning tasks (2 points)
# MAGIC
# MAGIC This advanced task involves experimenting with the classifiers provided by the Spark machine learning library. Time series data collected in the [ProCem](https://www.senecc.fi/projects/procem-2) research project is used as the training and test data. Similar data in a slightly different format was used in the first tasks of weekly exercise 3.
# MAGIC
# MAGIC The folder `assignment/energy/procem_13m.parquet` in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) contains the time series data in Parquet format.
# MAGIC
# MAGIC #### Data description
# MAGIC
# MAGIC The dataset contains time series data from a period of 13 months (from the beginning of May 2023 to the end of May 2024). Each row contains the average of the measured values for a single minute. The following columns are included in the data:
# MAGIC
# MAGIC | column name        | column type   | description |
# MAGIC | ------------------ | ------------- | ----------- |
# MAGIC | time               | long          | The UNIX timestamp in second precision |
# MAGIC | temperature        | double        | The temperature measured by the weather station on top of Sähkötalo (`°C`) |
# MAGIC | humidity           | double        | The humidity measured by the weather station on top of Sähkötalo (`%`) |
# MAGIC | wind_speed         | double        | The wind speed measured by the weather station on top of Sähkötalo (`m/s`) |
# MAGIC | power_tenants      | double        | The total combined electricity power used by the tenants on Kampusareena (`W`) |
# MAGIC | power_maintenance  | double        | The total combined electricity power used by the building maintenance systems on Kampusareena (`W`) |
# MAGIC | power_solar_panels | double        | The total electricity power produced by the solar panels on Kampusareena (`W`) |
# MAGIC | electricity_price  | double        | The market price for electricity in Finland (`€/MWh`) |
# MAGIC
# MAGIC There are some missing values that need to be removed before using the data for training or testing. However, only the minimal amount of rows should be removed for each test case.
# MAGIC
# MAGIC ### Tasks
# MAGIC
# MAGIC - The main task is to train and test a machine learning model with [Random forest classifier](https://spark.apache.org/docs/3.5.0/ml-classification-regression.html#random-forests) in six different cases:
# MAGIC     - Predict the month (1-12) using the three weather measurements (temperature, humidity, and wind speed) as input
# MAGIC     - Predict the month (1-12) using the three power measurements (tenants, maintenance, and solar panels) as input
# MAGIC     - Predict the month (1-12) using all seven measurements (weather values, power values, and price) as input
# MAGIC     - Predict the hour of the day (0-23) using the three weather measurements (temperature, humidity, and wind speed) as input
# MAGIC     - Predict the hour of the day (0-23) using the three power measurements (tenants, maintenance, and solar panels) as input
# MAGIC     - Predict the hour of the day (0-23) using all seven measurements (weather values, power values, and price) as input
# MAGIC - For each of the six case you are asked to:
# MAGIC     1. Clean the source dataset from rows with missing values.
# MAGIC     2. Split the dataset into training and test parts.
# MAGIC     3. Train the ML model using a Random forest classifier with case-specific input and prediction.
# MAGIC     4. Evaluate the accuracy of the model with Spark built-in multiclass classification evaluator.
# MAGIC     5. Further evaluate the accuracy of the model with a custom build evaluator which should do the following:
# MAGIC         - calculate the percentage of correct predictions
# MAGIC             - this should correspond to the accuracy value from the built-in accuracy evaluator
# MAGIC         - calculate the percentage of predictions that were at most one away from the correct predictions taking into account the cyclic nature of the month and hour values:
# MAGIC             - if the correct month value was `5`, then acceptable predictions would be `4`, `5`, or `6`
# MAGIC             - if the correct month value was `1`, then acceptable predictions would be `12`, `1`, or `2`
# MAGIC             - if the correct month value was `12`, then acceptable predictions would be `11`, `12`, or `1`
# MAGIC         - calculate the percentage of predictions that were at most two away from the correct predictions taking into account the cyclic nature of the month and hour values:
# MAGIC             - if the correct month value was `5`, then acceptable predictions would be from `3` to `7`
# MAGIC             - if the correct month value was `1`, then acceptable predictions would be from `11` to `12` and from `1` to `3`
# MAGIC             - if the correct month value was `12`, then acceptable predictions would be from `10` to `12` and from `1` to `2`
# MAGIC         - calculate the average probability the model predicts for the correct value
# MAGIC             - the probabilities for a single prediction can be found from the `probability` column after the predictions have been made with the model
# MAGIC - As the final part of this advanced task, you are asked to do the same experiments (training+evaluation) with two further cases of your own choosing:
# MAGIC     - you can decide on the input columns yourself
# MAGIC     - you can decide the predicted attribute yourself
# MAGIC     - you can try some other classifier other than the random forest one if you want
# MAGIC
# MAGIC In all cases you are free to choose the training parameters as you wish.<br>
# MAGIC Note that it is advisable that while you are building your task code to only use a portion of the full 13-month dataset in the initial experiments.

# COMMAND ----------

from pyspark.ml.classification import RandomForestClassifier, RandomForestClassificationModel
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array


# COMMAND ----------

file_parquet = "abfss://shared@tunics320f2024gen2.dfs.core.windows.net/assignment/energy/procem_13m.parquet"
procem_DF: DataFrame = spark.read.parquet(file_parquet)

# COMMAND ----------

# Vector assembler for case 1 and 4
vectorAssembler: VectorAssembler = VectorAssembler().setInputCols(["temperature", "humidity", "wind_speed"]).setOutputCol("features")
# Vector assembler for case 2 and 5
vectorAssembler2: VectorAssembler = VectorAssembler().setInputCols(["power_tenants", "power_maintenance", "power_solar_panels"]).setOutputCol("features")
# Vector assembler for case 3 and 6
vectorAssembler3: VectorAssembler = VectorAssembler().setInputCols(["temperature", "humidity", "wind_speed", "power_tenants", "power_maintenance", "power_solar_panels", "electricity_price"]).setOutputCol("features")

# COMMAND ----------

time_DF: DataFrame = procem_DF \
  .withColumn("time", f.from_utc_timestamp(f.from_unixtime(f.col("time")), "Europe/Helsinki"))
month_DF: DataFrame = time_DF \
  .withColumn("label", f.month("time"))
hour_DF: DataFrame = time_DF \
  .withColumn("label", f.hour("time"))

# COMMAND ----------

# Case 1
weather_measurement_month_DF: DataFrame = month_DF \
  .select("label", "temperature", "humidity", "wind_speed") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in month_DF.columns])) \
  
assembled_weather_measurement_month_DF: DataFrame = vectorAssembler.transform(weather_measurement_month_DF)
train_weather_measurement_month_data, test_weather_measurement_month_data = assembled_weather_measurement_month_DF.randomSplit([0.8, 0.2])

# Case 4
weather_measurement_hour_DF: DataFrame = hour_DF \
  .select("label", "temperature", "humidity", "wind_speed") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in hour_DF.columns])) \

assembled_weather_measurement_hour_DF: DataFrame = vectorAssembler.transform(weather_measurement_hour_DF)
train_weather_measurement_hour_data, test_weather_measurement_hour_data = assembled_weather_measurement_hour_DF.randomSplit([0.8, 0.2])

# COMMAND ----------

# Case 2
power_measurement_month_DF: DataFrame = month_DF \
  .select("label", "power_tenants", "power_maintenance", "power_solar_panels") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in month_DF.columns])) \

assembled_power_measurement_month_DF: DataFrame = vectorAssembler2.transform(power_measurement_month_DF)
train_power_measurement_month_data, test_power_measurement_month_data = assembled_power_measurement_month_DF.randomSplit([0.8, 0.2])

# Case 5
power_measurement_hour_DF: DataFrame = hour_DF \
  .select("label", "power_tenants", "power_maintenance", "power_solar_panels") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in hour_DF.columns])) \

assembled_power_measurement_hour_DF: DataFrame = vectorAssembler2.transform(power_measurement_hour_DF)
train_power_measurement_hour_data, test_power_measurement_hour_data = assembled_power_measurement_hour_DF.randomSplit([0.8, 0.2])

# COMMAND ----------

# Case 3
all_seven_month_DF: DataFrame = month_DF \
  .select("label", "temperature", "humidity", "wind_speed", "power_tenants", "power_maintenance", "power_solar_panels", "electricity_price") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in month_DF.columns])) \

assembled_all_seven_month_DF: DataFrame = vectorAssembler3.transform(all_seven_month_DF)
train_all_seven_month_data, test_all_seven_month_data = assembled_all_seven_month_DF.randomSplit([0.8, 0.2])

# Case 6
all_seven_hour_DF: DataFrame = hour_DF \
  .select("label", "temperature", "humidity", "wind_speed", "power_tenants", "power_maintenance", "power_solar_panels", "electricity_price") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in hour_DF.columns])) \

assembled_all_seven_hour_DF: DataFrame = vectorAssembler3.transform(all_seven_hour_DF)
train_all_seven_hour_data, test_all_seven_hour_data = assembled_all_seven_hour_DF.randomSplit([0.8, 0.2])

# COMMAND ----------

rf_classifier: RandomForestClassifier = RandomForestClassifier(featuresCol="features", labelCol="label", numTrees=50, maxDepth=10)

evaluator = MulticlassClassificationEvaluator(
  labelCol="label",
  predictionCol="prediction",
  metricName="accuracy"
)

# Create the schema for final result contains all cases
result_schema = StructType([
  StructField("classifier", StringType(), True),
  StructField("input", StringType(), True),
  StructField("label", StringType(), True),
  StructField("correct", DoubleType(), True),
  StructField("one_away", DoubleType(), True),
  StructField("two_away", DoubleType(), True),
  StructField("avg_correct_probability", DoubleType(), True)
])

# COMMAND ----------

# Create all Random Forest models and predictions for each models in all cases
weather_measurement_month_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_weather_measurement_month_data)
weather_measurement_month_predictions = weather_measurement_month_rf_model.transform(test_weather_measurement_month_data)

weather_measurement_hour_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_weather_measurement_hour_data)
weather_measurement_hour_predictions = weather_measurement_hour_rf_model.transform(test_weather_measurement_hour_data)

power_measurement_month_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_power_measurement_month_data)
power_measurement_month_predictions = power_measurement_month_rf_model.transform(test_power_measurement_month_data)

power_measurement_hour_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_power_measurement_hour_data)
power_measurement_hour_predictions = power_measurement_hour_rf_model.transform(test_power_measurement_hour_data)

all_seven_month_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_all_seven_month_data)
all_seven_month_predictions = all_seven_month_rf_model.transform(test_all_seven_month_data)

all_seven_hour_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_all_seven_hour_data)
all_seven_hour_predictions = all_seven_hour_rf_model.transform(test_all_seven_hour_data)


# COMMAND ----------

# Evaluate the accuracy for all cases
weather_measurement_month_accuracy = evaluator.evaluate(weather_measurement_month_predictions)
weather_measurement_hour_accuracy = evaluator.evaluate(weather_measurement_hour_predictions)

power_measurement_month_accuracy = evaluator.evaluate(power_measurement_month_predictions)
power_measurement_hour_accuracy = evaluator.evaluate(power_measurement_hour_predictions)

all_seven_month_accuracy = evaluator.evaluate(all_seven_month_predictions)
all_seven_hour_accuracy = evaluator.evaluate(all_seven_hour_predictions)

# COMMAND ----------

print("Training a 'RandomForest' model to predict 'month' based on input 'temperature,humidity,wind_speed'.")
print(f"The accuracy of the model is {weather_measurement_month_accuracy:.4f}.")

print("Training a 'RandomForest' model to predict 'hour' based on input 'temperature,humidity,wind_speed'.")
print(f"The accuracy of the model is {weather_measurement_hour_accuracy:.4f}.")

print("Training a 'RandomForest' model to predict 'month' based on input 'power_tenants,power_maintenance,power_solar_panels'.")
print(f"The accuracy of the model is {power_measurement_month_accuracy:.4f}.")

print("Training a 'RandomForest' model to predict 'hour' based on input 'power_tenants,power_maintenance,power_solar_panels'.")
print(f"The accuracy of the model is {power_measurement_hour_accuracy:.4f}.")

print("Training a 'RandomForest' model to predict 'month' based on input 'temperature,humidity,wind_speed,power_tenants,power_maintenance,power_solar_panels,electricity_price'.")
print(f"The accuracy of the model is {all_seven_month_accuracy:.4f}")

print("Training a 'RandomForest' model to predict 'hour' based on input 'temperature,humidity,wind_speed,power_tenants,power_maintenance,power_solar_panels,electricity_price'.")
print(f"The accuracy of the model is {all_seven_hour_accuracy:.4f}")


# COMMAND ----------

def custom_evaluator(predictions, modulo = 12):
  """
  Custom evaluator for the given predictions.
  param: predictions DataFrame
  return: dict with the following keys: accuracy, percentage_one_away, percentage_two_away, average_correct_probability
  """
  predictions = predictions.withColumn("is_correct", f.col("label") == f.col("prediction"))

  predictions = predictions.withColumn(
    "is_one_away",
    (f.abs(f.col("label") - f.col("prediction")) <= 1) |
    (f.abs(f.col("label") - f.col("prediction")) >= modulo - 1)
  )

  predictions = predictions.withColumn(
    "is_two_away",
    (f.abs(f.col("label") - f.col("prediction")) <= 2) |
    (f.abs(f.col("label") - f.col("prediction")) >= modulo - 2)
  )

  predictions = predictions.withColumn("probability_array", vector_to_array(f.col("probability")))

  predictions = predictions.withColumn(
    "correct_probability",
    f.expr("element_at(probability_array, cast(label + 1 as int))")
  )

  total_count = predictions.count()
  correct_count = predictions.filter(f.col("is_correct")).count()
  one_away_count = predictions.filter(f.col("is_one_away")).count()
  two_away_count = predictions.filter(f.col("is_two_away")).count()
  avg_correct_probability = predictions.agg(f.avg("correct_probability")).collect()[0][0]

  accuracy = correct_count / total_count
  percentage_one_away = one_away_count / total_count
  percentage_two_away = two_away_count / total_count

  return {
    "accuracy": round(accuracy,2),
    "percentage_one_away": round(percentage_one_away,2),
    "percentage_two_away": round(percentage_two_away,2),
    "average_correct_probability": round(avg_correct_probability,2)
  }

# COMMAND ----------

# Retrive metrics from custom evaluator for all cases. Metrics are: accuracy, percentage_one_away, percentage_two_away, average_correct_probability
weather_measurement_month_metrics = custom_evaluator(weather_measurement_month_predictions, 12)
weather_measurement_hour_metrics = custom_evaluator(weather_measurement_hour_predictions, 24)

power_measurement_month_metrics = custom_evaluator(power_measurement_month_predictions, 12)
power_measurement_hour_metrics = custom_evaluator(power_measurement_hour_predictions, 24)

all_seven_month_metrics = custom_evaluator(all_seven_month_predictions, 12)
all_seven_hour_metrics = custom_evaluator(all_seven_hour_predictions, 24)

# COMMAND ----------

# Create dataframe which contains all metrics from all cases
result_df = spark.createDataFrame([
  {"classifier": "RandomForest", "input": "weather measurements", "label":"month", "correct": weather_measurement_month_metrics["accuracy"], "one_away": weather_measurement_month_metrics["percentage_one_away"], "two_away": weather_measurement_month_metrics["percentage_two_away"], "avg_correct_probability": weather_measurement_month_metrics["average_correct_probability"]},

  {"classifier": "RandomForest", "input": "weather measurements", "label":"hour", "correct": weather_measurement_hour_metrics["accuracy"], "one_away": weather_measurement_hour_metrics["percentage_one_away"], "two_away": weather_measurement_hour_metrics["percentage_two_away"], "avg_correct_probability": weather_measurement_hour_metrics["average_correct_probability"]},

  {"classifier": "RandomForest", "input": "power measurements", "label":"month", "correct": power_measurement_month_metrics["accuracy"], "one_away": power_measurement_month_metrics["percentage_one_away"], "two_away": power_measurement_month_metrics["percentage_two_away"], "avg_correct_probability": power_measurement_month_metrics["average_correct_probability"]},

  {"classifier": "RandomForest", "input": "power measurements", "label":"hour", "correct": power_measurement_hour_metrics["accuracy"], "one_away": power_measurement_hour_metrics["percentage_one_away"], "two_away": power_measurement_hour_metrics["percentage_two_away"], "avg_correct_probability": power_measurement_hour_metrics["average_correct_probability"]},
  
  {"classifier": "RandomForest", "input": "all 7", "label":"month", "correct": all_seven_month_metrics["accuracy"], "one_away": all_seven_month_metrics["percentage_one_away"], "two_away": all_seven_month_metrics["percentage_two_away"], "avg_correct_probability": all_seven_month_metrics["average_correct_probability"]},

  {"classifier": "RandomForest", "input": "all 7", "label":"hour", "correct": all_seven_hour_metrics["accuracy"], "one_away": all_seven_hour_metrics["percentage_one_away"], "two_away": all_seven_hour_metrics["percentage_two_away"], "avg_correct_probability": all_seven_hour_metrics["average_correct_probability"]}
], schema=result_schema)

result_df.show()

# COMMAND ----------

from pyspark.ml.classification import DecisionTreeClassifier

# COMMAND ----------

day_DF: DataFrame = time_DF.withColumn("label", f.dayofweek("time"))

# Initialize custom dataframe which use day of week as label and power_tenants, power_maintenance and electricity_price as features
custom_measurement_day_DF: DataFrame = day_DF \
  .select("label", "power_tenants", "power_maintenance", "electricity_price") \
  .filter(" AND ".join([f"{c} IS NOT NULL" for c in day_DF.columns])) \

customer_vectorAssembler = VectorAssembler().setInputCols(["power_tenants", "power_maintenance", "electricity_price"]).setOutputCol("features")

assembled_custom_measurement_day_DF: DataFrame = customer_vectorAssembler.transform(custom_measurement_day_DF)
train_custom_measurement_day_DF, test_custom_measurement_day_DF = assembled_custom_measurement_day_DF.randomSplit([0.8, 0.2])

# COMMAND ----------

# Use Random Forest to train the model and predict the accuracy
custom_measurement_day_rf_model: RandomForestClassificationModel = rf_classifier.fit(train_custom_measurement_day_DF)
custom_measurement_day_rf_predictions = custom_measurement_day_rf_model.transform(test_custom_measurement_day_DF)

# Calculate the custom metrics 
custom_measurement_day_rf_metrics = custom_evaluator(custom_measurement_day_rf_predictions, 7)


# COMMAND ----------

# Decision tree classifier
dt = DecisionTreeClassifier(labelCol="label", featuresCol="features", maxDepth=5)

# Use Decision Tree to train the model and predict the accuracy
custom_measurement_day_dt_model = dt.fit(train_custom_measurement_day_DF)
custom_measurement_day_dt_predictions = custom_measurement_day_dt_model.transform(test_custom_measurement_day_DF)


# Calculate the custom metrics
custom_measurement_day_dt_metrics = custom_evaluator(custom_measurement_day_dt_predictions, 7)

# COMMAND ----------

# 
custom_result_df = spark.createDataFrame([
  {"classifier": "Random Forest", "input": "power_te, power_ma, ele_pri", "label": "day", "correct": custom_measurement_day_rf_metrics["accuracy"], "one_away": custom_measurement_day_rf_metrics["percentage_one_away"], "two_away": custom_measurement_day_rf_metrics["percentage_two_away"], "avg_correct_probability": custom_measurement_day_rf_metrics["average_correct_probability"]},
  {"classifier": "Decision Tree", "input": "power_te, power_ma, ele_pri", "label": "day", "correct": custom_measurement_day_dt_metrics["accuracy"], "one_away": custom_measurement_day_dt_metrics["percentage_one_away"], "two_away": custom_measurement_day_dt_metrics["percentage_two_away"], "avg_correct_probability": custom_measurement_day_dt_metrics["average_correct_probability"]}
], schema=result_schema)

custom_result_df.show()