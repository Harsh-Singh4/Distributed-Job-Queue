import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import test from "node:test";
import { withQueue } from "./queue-fixture.ts";

test("passwords are salted, enrollment is single-use, and sessions expire and revoke", () => withQueue(async (queue) => {
  const auth = await import("../src/accounts.ts");
  const password = randomUUID() + " strong test password";
  const username = "owner-" + randomUUID().slice(0, 8);
  assert.equal(auth.strongPassword("short"), false);
  assert.equal(auth.strongPassword("😀".repeat(70)), false);
  const firstHash = await auth.hashPassword(password);
  assert.notEqual(firstHash, await auth.hashPassword(password));
  assert.equal(await auth.verifyPassword(password, firstHash), true);
  assert.equal(await auth.verifyPassword(password + "wrong", firstHash), false);

  const key = await auth.provisionAccount(username, "admin");
  const [one, two] = await Promise.all([
    auth.enrollAccount(username, key, password), auth.enrollAccount(username, key, password),
  ]);
  assert.equal([one, two].filter(Boolean).length, 1);
  const account = one ?? two!;
  assert.equal(await auth.loginAccount(username, "wrong password"), undefined);
  assert.equal((await auth.loginAccount(username, password))?.id, account.id);

  const token = (await auth.issueSession(account))!;
  assert.equal((await auth.sessionAccount(token))?.id, account.id);
  const { rows } = await queue.db.query<{ token_hash: string }>("SELECT token_hash FROM account_sessions");
  assert.match(rows[0].token_hash, /^[a-f0-9]{64}$/);
  assert.notEqual(rows[0].token_hash, token);

  await queue.db.query("UPDATE account_sessions SET expires_at = now() - interval '1 second'");
  assert.equal(await auth.sessionAccount(token), undefined);
  await auth.purgeExpiredSessions();
  const revocable = (await auth.issueSession(account))!;
  await auth.revokeSession(revocable);
  assert.equal(await auth.sessionAccount(revocable), undefined);

  const beforeReset = (await auth.issueSession(account))!;
  const replacement = await auth.provisionAccount(username, "member", true);
  assert.equal(await auth.sessionAccount(beforeReset), undefined);
  assert.equal(await auth.issueSession(account), undefined);
  const recovered = await auth.enrollAccount(username, replacement, password + "new");
  assert.equal(recovered?.role, "admin");
  assert.equal(await auth.sessionAccount(beforeReset), undefined);
  assert.ok(auth.canReadOwner(account, null));
  assert.equal(auth.canReadOwner(account, "account:" + randomUUID()), false);
}));
