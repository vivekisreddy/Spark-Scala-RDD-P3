// Query4.scala
// For each table, return:
// (tableID, totalPeople, flag)
// flag = "healthy" if all people at the table are healthy
// flag = "concern" if at least one sick person is present

val megaEventRDD = sc.textFile("file:///home/cs4433/Meta-Event.csv")
  .map(_.split(",")) // fields: id, name, table, test

// Map to (tableID, (1, isHealthy))
// isHealthy = 1 if healthy, 0 if sick
val tableStatsRDD = megaEventRDD.map(fields => {
  val tableID = fields(2)
  val isHealthy = if (fields(3).equalsIgnoreCase("not-sick")) 1 else 0
  (tableID, (1, isHealthy))
})

// Aggregate per table
val aggregatedRDD = tableStatsRDD.reduceByKey {
  case ((count1, healthy1), (count2, healthy2)) =>
    (count1 + count2, healthy1 + healthy2)
}

// Determine flag
val resultRDD = aggregatedRDD.map {
  case (tableID, (totalPeople, healthyCount)) =>
    val flag =
      if (totalPeople == healthyCount) "healthy"
      else "concern"
    (tableID, totalPeople, flag)
}

// Output
println("Number of tables returned: " + resultRDD.count())
println("Sample results (table, totalPeople, flag):")
resultRDD.take(10).foreach(println)
