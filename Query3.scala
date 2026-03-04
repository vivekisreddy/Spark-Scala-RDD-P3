// Query3.scala
// Identify all healthy people sitting at tables with at least one sick person

// Read the Mega-Event file
val megaEventRDD = sc.textFile("file:///home/cs4433/Meta-Event.csv")
  .map(_.split(",")) // Split CSV lines into fields: id, name, table, test

// Get the set of tables that have at least one sick person
val sickTables = megaEventRDD
  .filter(fields => fields(3).equalsIgnoreCase("sick"))
  .map(fields => fields(2)) // table ID
  .distinct()
  .collect()
  .toSet

// Broadcast the set of sick tables for efficiency
val sickTablesBC = sc.broadcast(sickTables)

// Select healthy people sitting at any of the sick tables
val healthyAtRiskRDD = megaEventRDD
  .filter(fields => fields(3).equalsIgnoreCase("not-sick") && sickTablesBC.value.contains(fields(2)))
  .map(fields => (fields(0), fields(2))) // id, table
  .distinct() // remove duplicates

// Display results
println("Number of healthy people at risk: " + healthyAtRiskRDD.count())
println("Sample healthy people at risk (id, table):")
healthyAtRiskRDD.take(10).foreach(println)
