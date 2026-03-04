// Load Mega-Event-No-Disclosure
val megaRDD = sc.textFile("file:///home/cs4433/Meta-Event-No-Disclosure.csv")
  .map(_.split(","))  // split by comma
  .map(fields => (fields(0).trim, fields(1).trim, fields(2).trim)) // (id, name, table)

// Load Reported-Illnesses and get sick IDs
val reportedRDD = sc.textFile("file:///home/cs4433/Reported-Illnesses.csv")
  .map(_.split(","))
  .filter(fields => fields(1).trim == "sick")   // only sick people
  .map(fields => fields(0).trim)

// Broadcast sick IDs for efficient lookup
val sickSet = reportedRDD.collect().toSet
val sickBC = sc.broadcast(sickSet)

// Separate Mega RDD into sick and healthy
val sickPeople = megaRDD.filter { case (id, _, _) => sickBC.value.contains(id) }
val healthyPeople = megaRDD.filter { case (id, _, _) => !sickBC.value.contains(id) }

// Map: table -> sick IDs
val sickTables = sickPeople.map { case (id, _, table) => (table, id) }.groupByKey()

// Map: table -> healthy people
val healthyTables = healthyPeople.map { case (id, name, table) => (table, (id, name)) }

// Join healthy tables with sick tables to find at-risk healthy people
val atRisk = healthyTables.join(sickTables)
  .map { case (_, (healthyPerson, _)) => healthyPerson } // extract healthy (id, name)
  .distinct()  // remove duplicates

// Count and show some sample results
println("Number of healthy people at risk: " + atRisk.count())
println("Sample healthy people at risk (id, name):")
atRisk.take(10).foreach(println)
