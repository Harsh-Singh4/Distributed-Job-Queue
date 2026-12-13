import { provisionAccount } from "../src/accounts.ts";
import { db } from "../src/db.ts";

try {
  const [operation, username, option] = process.argv.slice(2);
  if (!username || !["create", "reset"].includes(operation) || (option && option !== "--admin")) {
    throw new Error("Usage: node --import tsx scripts/Manage-Account.mjs create|reset USERNAME [--admin]");
  }
  const token = await provisionAccount(username, option === "--admin" ? "admin" : "member", operation === "reset");
  console.log(token);
} finally {
  await db.end();
}
