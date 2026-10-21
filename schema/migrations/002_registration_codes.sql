-- 迁移 v1 → v2：一次性注册码持久化
-- 目的：进程重启后，已消费的注册码不得复活（设计 §7.1“一次性注册码，consumed on use”）。
-- 只新增表，不改既有列；新库先执行 schema.sql(v1) 再执行本迁移。

CREATE TABLE registration_codes (
  code       TEXT PRIMARY KEY,
  note       TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL,
  used_at    INTEGER,
  used_by    TEXT
);

PRAGMA user_version = 2;
