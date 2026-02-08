# Databricks notebook source
# MAGIC %md
# MAGIC # COMP.CS.320 Data-Intensive Programming, Exercise 1
# MAGIC
# MAGIC This exercise is mostly introduction to the Azure Databricks notebook system.
# MAGIC
# MAGIC There are some basic programming tasks that can be done in either Scala or Python. The final two tasks are very basic Spark related tasks.
# MAGIC
# MAGIC This is the **Python** version, switch to the Scala version if you want to do the tasks in Scala.
# MAGIC
# MAGIC Each task has its own cell(s) for the code. Add your solutions to the cells. You are free to add more cells if you feel it is necessary. There are cells with test code or example output following most of the tasks that involve producing code.
# MAGIC
# MAGIC Don't forget to submit your solutions to Moodle.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1 - Read tutorial
# MAGIC
# MAGIC Read the "[Basics of using Databricks notebooks](https://adb-7895492183558578.18.azuredatabricks.net/?o=7895492183558578#notebook/2974598884121429)" tutorial notebook.
# MAGIC Clone the tutorial notebook to your own workspace and run at least the first couple code examples.
# MAGIC
# MAGIC To get a point from this task, add "done" (or something similar) to the following cell (after you have read the tutorial).

# COMMAND ----------

# MAGIC %md
# MAGIC Task 1 is done
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2 - Basic function
# MAGIC
# MAGIC Part 1:
# MAGIC
# MAGIC - Write a simple function `mySum` that takes two integer as parameters and returns their sum.
# MAGIC
# MAGIC Part 2:
# MAGIC
# MAGIC - Write a function `myTripleSum` that takes three integers as parameters and returns their sum.

# COMMAND ----------

def mySum(a,b) :
    return a + b


def myTripleSum(a,b,c) : 
    return a + b + c


# COMMAND ----------

# you can test your function by running both the previous and this cell

sum41 = mySum(20, 21)
if sum41 == 41:
    print(f"correct result: 20+21 = {sum41}")
else:
    print(f"wrong result: {sum41} != 41")
sum65 = myTripleSum(20, 21, 24)
if sum65 == 65:
    print(f"myTripleSum: correct result: 20+21+24 = {sum65}")
else:
    print(f"myTripleSum: wrong result: {sum65} != 65")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3 - Fibonacci numbers
# MAGIC
# MAGIC The Fibonacci numbers, `F_n`, are defined such that each number is the sum of the two preceding numbers. The first two Fibonacci numbers are:
# MAGIC
# MAGIC $$F_0 = 0 \qquad F_1 = 1$$
# MAGIC
# MAGIC In the following cell, write a **recursive** function, `fibonacci`, that takes in the index and returns the Fibonacci number. (no need for any optimized solution here)
# MAGIC

# COMMAND ----------

def fibonacci(n):
    if n == 0:
        return 0
    elif n == 1:
        return 1
    else:
        return fibonacci(n - 1) + fibonacci(n - 2)


# COMMAND ----------

fibo6 = fibonacci(6)
if fibo6 == 8:
    print("correct result: fibonacci(6) == 8")
else:
    print(f"wrong result: {fibo6} != 8")

fibo11 = fibonacci(11)
if fibo11 == 89:
    print("correct result: fibonacci(11) == 89")
else:
    print(f"wrong result: {fibo11} != 89")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4 - Higher order functions 1
# MAGIC
# MAGIC - `map` function can be used to transform the elements of a list.
# MAGIC - `reduce` function can be used to combine the elements of a list.
# MAGIC
# MAGIC Part 1:
# MAGIC
# MAGIC - Using the `myList`as a starting point, use function `map` to calculate the cube of each element, and then use the reduce function to calculate the sum of the cubes.
# MAGIC
# MAGIC Part 2:
# MAGIC
# MAGIC - Using functions `map` and `reduce`, find the largest value for f(x)=1+9*x-x^2 when the input values x are the values from `myList`.

# COMMAND ----------

from functools import reduce
from typing import List

myList: List[int] = [2, 3, 5, 7, 11, 13, 17, 19]

cubeSum: int = sum(map(lambda x : x ** 3, myList))

def f(x) : 
    return 1 + 9*x - x**2

value = map(f,myList)
largestValue: int = reduce(max,value)

print(f"Sum of cubes:                    {cubeSum}")
print(f"Largest value of f(x)=1+9*x-x^2:    {largestValue}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Example output:
# MAGIC
# MAGIC ```text
# MAGIC Sum of cubes:                    15803
# MAGIC Largest value of f(x)=1+9*x-x^2:    21
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5 - Higher order functions 2
# MAGIC
# MAGIC Explain the following Scala code snippet (Python versions given at the end). You can try the snippet piece by piece in a notebook cell or search help from Scaladoc ([https://www.scala-lang.org/api/2.12.x/](https://www.scala-lang.org/api/2.12.x/)).
# MAGIC
# MAGIC ```scala
# MAGIC "sheena is a punk rocker she is a punk punk"
# MAGIC     .split(" ")
# MAGIC     .map(s => (s, 1))
# MAGIC     .groupBy(p => p._1)
# MAGIC     .mapValues(v => v.length)
# MAGIC ```
# MAGIC
# MAGIC What about?
# MAGIC
# MAGIC ```scala
# MAGIC "sheena is a punk rocker she is a punk punk"
# MAGIC     .split(" ")
# MAGIC     .map((_, 1))
# MAGIC     .groupBy(_._1)
# MAGIC     .mapValues(v => v.map(_._2).reduce(_+_))
# MAGIC ```
# MAGIC
# MAGIC For those that don't want to learn anything about Scala, you can do the explanation using the following Python versions:
# MAGIC
# MAGIC First code snippet in Python:
# MAGIC
# MAGIC ```python
# MAGIC from itertools import groupby  # itertools.groupby requires the list to be sorted
# MAGIC {
# MAGIC     r: len(s)
# MAGIC     for r, s in {
# MAGIC         p: list(v)
# MAGIC         for p, v in groupby(
# MAGIC             sorted(
# MAGIC                 map(
# MAGIC                     lambda x: (x, 1),
# MAGIC                     "sheena is a punk rocker she is a punk punk".split(" ")
# MAGIC                 ),
# MAGIC                 key=lambda x: x[0]
# MAGIC             ),
# MAGIC             lambda x: x[0]
# MAGIC         )
# MAGIC     }.items()
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC Second code snippet in Python:
# MAGIC
# MAGIC ```python
# MAGIC from functools import reduce
# MAGIC {
# MAGIC     r: reduce(
# MAGIC         lambda x, y: x + y,
# MAGIC         map(lambda x: x[1], s)
# MAGIC     )
# MAGIC     for r, s in {
# MAGIC         p: list(v)
# MAGIC         for p, v in groupby(
# MAGIC             sorted(
# MAGIC                 map(
# MAGIC                     lambda x: (x, 1),
# MAGIC                     "sheena is a punk rocker she is a punk punk".split(" ")
# MAGIC                 ),
# MAGIC                 key=lambda x: x[0]
# MAGIC             ),
# MAGIC             lambda x: x[0]
# MAGIC         )
# MAGIC     }.items()
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC The Python code looks way too complex to be used like this. Normally you would forget functional programming paradigm in this case and code this in a different, more simpler way.

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from itertools import groupby  # itertools.groupby requires the list to be sorted
# MAGIC {
# MAGIC     r: len(s)
# MAGIC     for r, s in {
# MAGIC         p: list(v)
# MAGIC         for p, v in groupby(
# MAGIC             sorted(
# MAGIC                 map(
# MAGIC                     lambda x: (x, 1),
# MAGIC                     "sheena is a punk rocker she is a punk punk".split(" ")
# MAGIC                 ),
# MAGIC                 key=lambda x: x[0]
# MAGIC             ),
# MAGIC             lambda x: x[0]
# MAGIC         )
# MAGIC     }.items()
# MAGIC }
# MAGIC ```
# MAGIC For this first code snippet, it will basically create a dictionary to map the key, which is the word, to the payload, which is the number of occurence in the sentence. First,
# MAGIC  ```python 
# MAGIC     map(
# MAGIC       lambda x: (x, 1),
# MAGIC       "sheena is a punk rocker she is a punk punk".split(" ")
# MAGIC        ),               
# MAGIC ```
# MAGIC The .split() method will create a list whose element will be each word in the sentence. Then it use map() to transform each word into a tuple with the form ("sheena",1). Then 
# MAGIC the sorted() will sort the list of tuple based on the first element, which is the word. After that, it use groupby() function to groups consecutive identical elements based on the key function and the example of 1 element will be like this  ('is', [('is', 1), ('is', 1)]). Consecutively, it will convert the group of occurence to list and create a dictionary based on this. And for the outermost layer, it will use len() to count the number of element in the list, which is also the number of occurence of the word in sentence. It creates a dictionary with the key  - the word and payload - number of occurence
# MAGIC
# MAGIC The code in python is more complex in comparison with that one in Scala with the same purpose. 
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ```python
# MAGIC from functools import reduce
# MAGIC {
# MAGIC     r: reduce(
# MAGIC         lambda x, y: x + y,
# MAGIC         map(lambda x: x[1], s)
# MAGIC     )
# MAGIC     for r, s in {
# MAGIC         p: list(v)
# MAGIC         for p, v in groupby(
# MAGIC             sorted(
# MAGIC                 map(
# MAGIC                     lambda x: (x, 1),
# MAGIC                     "sheena is a punk rocker she is a punk punk".split(" ")
# MAGIC                 ),
# MAGIC                 key=lambda x: x[0]
# MAGIC             ),
# MAGIC             lambda x: x[0]
# MAGIC         )
# MAGIC     }.items()
# MAGIC } 
# MAGIC ```
# MAGIC This part of code is the same with the first code snippet, which will create a dictionary whose value is word and payload is a list of tuples
# MAGIC ```python 
# MAGIC     for r, s in {
# MAGIC         p: list(v)
# MAGIC         for p, v in groupby(
# MAGIC             sorted(
# MAGIC                 map(
# MAGIC                     lambda x: (x, 1),
# MAGIC                     "sheena is a punk rocker she is a punk punk".split(" ")
# MAGIC                 ),
# MAGIC                 key=lambda x: x[0]
# MAGIC             ),
# MAGIC             lambda x: x[0]
# MAGIC         )
# MAGIC     }.items()
# MAGIC   ```
# MAGIC
# MAGIC But here instead of using len() function, it will use reduce to calculate the occurence of word
# MAGIC ```python 
# MAGIC       r: reduce(
# MAGIC         lambda x, y: x + y,
# MAGIC         map(lambda x: x[1], s)
# MAGIC     )
# MAGIC     for r, s in {}.items()
# MAGIC     ```
# MAGIC s is the list of tuples. It use map to extract second element from each tuple. Then the reduce() will add the number together and return the total occurence of word. Finally, it will also return the dictionary as in the first code snippet

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 6 - Approximation for fifth root
# MAGIC
# MAGIC Write a function, `fifthRoot`, that returns an approximate value for the fifth root of the input. Use the Newton's method, [https://en.wikipedia.org/wiki/Newton's_method](https://en.wikipedia.org/wiki/Newton%27s_method), with the initial guess of 1. For the fifth root this Newton's method translates to:
# MAGIC
# MAGIC $$y_0 = 1$$
# MAGIC $$y_{n+1} = \frac{1}{5}\bigg(4y_n + \frac{x}{y_n^4}\bigg) $$
# MAGIC
# MAGIC where `x` is the input value and `y_n` is the guess for the cube root after `n` iterations.
# MAGIC
# MAGIC Example steps when `x=32`:
# MAGIC
# MAGIC $$y_0 = 1$$
# MAGIC $$y_1 = \frac{1}{5}\big(4*1 + \frac{32}{1^4}\big) = 7.2$$
# MAGIC
# MAGIC $$y_2 = \frac{1}{5}\big(4*7.2 + \frac{32}{7.2^4}\big) = 5.76238$$
# MAGIC
# MAGIC $$y_3 = \frac{1}{5}\big(4*5.76238 + \frac{32}{5.76238^4}\big) = 4.61571$$
# MAGIC
# MAGIC $$y_4 = \frac{1}{5}\big(4*4.61571 + \frac{32}{4.61571^4}\big) = 3.70667$$
# MAGIC
# MAGIC $$...$$
# MAGIC
# MAGIC You will have to decide yourself on what is the condition for stopping the iterations. (you can add parameters to the function if you think it is necessary)
# MAGIC
# MAGIC Note, if your code is running for hundreds or thousands of iterations, you are either doing something wrong or trying to calculate too precise values.

# COMMAND ----------

def fifthRoot(x: float) -> float:
    tolerance: float = 1e-7
    max_iterations: int = 100
    # Handle negative input
    if x < 0:
        # For negative numbers, use the absolute value and return the negative root
        return -fifthRoot(-x)
    
    # Initial guess
    y_n = 1.0
    
    for _ in range(max_iterations):
        # Calculate the next estimate using Newton's method formula
        y_n1 = (1/5) * (4 * y_n + (x / (y_n ** 4)))
        
        # Check for convergence
        if abs(y_n1 - y_n) < tolerance:
            break
        
        # Update y_n for the next iteration
        y_n = y_n1
    
    return y_n



print(f"Fifth root of 32:       {fifthRoot(32)}")
print(f"Fifth root of 3125:     {fifthRoot(3125)}")
print(f"Fifth root of 10^10:    {fifthRoot(1e10)}")
print(f"Fifth root of 10^(-10): {fifthRoot(1e-10)}")
print(f"Fifth root of -243:     {fifthRoot(-243)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Example output
# MAGIC
# MAGIC (the exact values are not important, but the results should be close enough)
# MAGIC
# MAGIC ```text
# MAGIC Fifth root of 32:       2.0000000000000244
# MAGIC Fifth root of 3125:     5.000000000000007
# MAGIC Fifth root of 10^10:    100.00000005161067
# MAGIC Fifth root of 10^(-10): 0.010000000000000012
# MAGIC Fifth root of -243:     -3.0000000040240726
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 7 - First Spark task
# MAGIC
# MAGIC Create and display a DataFrame with your own data similarly as was done in the tutorial notebook.
# MAGIC
# MAGIC Then fetch the number of rows from the DataFrame.

# COMMAND ----------

from pyspark.sql import DataFrame


# Correct URL for the CSV file
myData = "abfss://students@tunics320f2024gen2.dfs.core.windows.net/hai chu/Week1/zipcodes.csv"

# Use format("csv") to read a CSV file
myDF: DataFrame = spark.read.csv(myData, header = True)
myDF.show()


# COMMAND ----------

numberOfRows: int = myDF.count()

print(f"Number of rows in the DataFrame: {numberOfRows}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Example output
# MAGIC (the actual data can be totally different):
# MAGIC
# MAGIC ```text
# MAGIC +----------------------+-------+------+
# MAGIC |                  Name|Founded|Titles|
# MAGIC +----------------------+-------+------+
# MAGIC |               Arsenal|   1886|    13|
# MAGIC |               Chelsea|   1905|     6|
# MAGIC |             Liverpool|   1892|    19|
# MAGIC |       Manchester City|   1880|     9|
# MAGIC |     Manchester United|   1878|    20|
# MAGIC |Tottenham Hotspur F.C.|   1882|     2|
# MAGIC +----------------------+-------+------+
# MAGIC Number of rows in the DataFrame: 6
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 8 - Second Spark task
# MAGIC
# MAGIC The CSV file `numbers.csv` contains some data on how to spell numbers in different languages. The file is located in the [Shared container](https://portal.azure.com/#view/Microsoft_Azure_Storage/ContainerMenuBlade/~/overview/storageAccountId/%2Fsubscriptions%2Fe0c78478-e7f8-429c-a25f-015eae9f54bb%2FresourceGroups%2Ftuni-cs320-f2024-rg%2Fproviders%2FMicrosoft.Storage%2FstorageAccounts%2Ftunics320f2024gen2/path/shared/etag/%220x8DBB0695B02FFFE%22/defaultEncryptionScope/%24account-encryption-key/denyEncryptionScopeOverride~/false/defaultId//publicAccessVal/None) in folder `exercises/ex1`.
# MAGIC
# MAGIC Load the data from the file into a DataFrame and display it.
# MAGIC
# MAGIC Also, calculate the number of rows in the DataFrame.

# COMMAND ----------

file_path = "abfss://shared@tunics320f2024gen2.dfs.core.windows.net/exercises/ex1/numbers.csv"
numberDF: DataFrame = spark.read.csv(file_path, header = True)

numberDF.show()


# COMMAND ----------

numberOfNumbers: int = numberDF.count()

print(f"Number of rows in the number DataFrame: {numberOfNumbers}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##### Example output:
# MAGIC
# MAGIC ```text
# MAGIC +------+-------+---------+-------+------+
# MAGIC |number|English|  Finnish|Swedish|German|
# MAGIC +------+-------+---------+-------+------+
# MAGIC |     1|    one|     yksi|    ett|  eins|
# MAGIC |     2|    two|    kaksi|    twå|  zwei|
# MAGIC |     3|  three|    kolme|    tre|  drei|
# MAGIC |     4|   four|    neljä|   fyra|  vier|
# MAGIC |     5|   five|    viisi|    fem|  fünf|
# MAGIC |     6|    six|    kuusi|    sex| sechs|
# MAGIC |     7|  seven|seitsemän|    sju|sieben|
# MAGIC |     8|  eight|kahdeksan|   åtta|  acht|
# MAGIC |     9|   nine| yhdeksän|    nio|  neun|
# MAGIC |    10|    ten| kymmenen|    tio|  zehn|
# MAGIC +------+-------+---------+-------+------+
# MAGIC Number of rows in the number DataFrame: 10
# MAGIC ```
