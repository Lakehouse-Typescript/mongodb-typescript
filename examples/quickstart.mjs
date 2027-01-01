import { MongoDB } from "mongodb-database"

const db = await MongoDB.open()
try {
  const users = db.collection("users")
  await users.createIndex({ email: 1 }, { unique: true })
  await users.insertMany([
    { name: "Ada", email: "ada@example.org", age: 31 },
    { name: "Ben", email: "ben@example.org", age: 17 }
  ])
  const adults = await users.find({ age: { $gte: 18 } })
    .sort({ age: -1 })
    .project({ _id: 0, name: 1 })
    .toArray()
  console.log(adults) // [{ name: "Ada" }]
} finally {
  await db.close()
}
