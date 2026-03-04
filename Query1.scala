// Query1.scala - run with: spark-shell -i Query1.scala

// Path to input CSV file
val filePath = "file:///home/cs4433/Meta-Event.csv"

// Load CSV file as RDD
val metaEventRDD = sc.textFile(filePath)

// Remove header
val header = metaEventRDD.first()
val dataRDD = metaEventRDD.filter(line => line != header)

// Filter sick people
val sickPeopleRDD = dataRDD
  .map(line => line.split(","))
  .filter(fields => fields(3).trim.equalsIgnoreCase("sick"))
  .map(fields => fields.mkString(","))

// Show count and sample
println("Number of sick people: " + sickPeopleRDD.count())
println("Sample sick people:")
sickPeopleRDD.take(10).foreach(println)
