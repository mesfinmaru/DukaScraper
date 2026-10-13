import asyncio, asyncpg, uuid
SQL = """SELECT task_id FROM job_tasks
    WHERE task_id = $1::uuid
       OR ($2 IS NOT NULL AND job_id = $3 AND dedupe_key = $2)
    LIMIT 1"""
async def main():
    conn = await asyncpg.connect(host="postgres", user="postgres", password="postgres", database="duka_system")
    for label, key in (("dedupe_key=None", None), ("dedupe_key='x'", "x")):
        try:
            row = await conn.fetchrow(SQL, str(uuid.uuid4()), key, "JOBTEST01")
            print(f"{label}: OK -> {row}")
        except Exception as e:
            print(f"{label}: {type(e).__name__}: {e}")
    await conn.close()
asyncio.run(main())
