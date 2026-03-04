// Query2.scala

// Load Mega-Event-No-Disclosure.csv
val metaEventNoDisclosureRDD = sc.textFile("file:///home/cs4433/Meta-Event-No-Disclosure.csv")
  .map(_.split(","))
  .filter(fields => fields.length >= 3)  // safety check
  .map(fields => (fields(0).trim, (fields(1).trim, fields(2).trim))) // (id -> (name, table))

// Load Reported-Illnesses.csv
val reportedIllnessesRDD = sc.textFile("file:///home/cs4433/Reported-Illnesses.csv")
  .map(_.split(","))
  .filter(fields => fields.length >= 2)  // safety check
  .map(fields => (fields(0).trim, fields(1).trim)) // (id -> test)

// Filter reported sick IDs
val reportedSickIDs = reportedIllnessesRDD
  .filter{ case (_, test) => test.equalsIgnoreCase("sick") }

// Join with Mega-Event-No-Disclosure
val sickPeopleRDD = metaEventNoDisclosureRDD
  .join(reportedSickIDs) // joins on id
  .map{ case (id, ((name, table), test)) => s"$id,$table" } // only id and table

println("Number of reported sick people in Mega-Event-No-Disclosure: " + sickPeopleRDD.count())
println("Sample reported sick people (id, table):")
sickPeopleRDD.take(10).foreach(println)
