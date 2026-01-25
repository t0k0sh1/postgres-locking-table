import threading
import time

import psycopg

DB_CONNINFO = (
    "host=localhost port=5432 dbname=locking_db user=postgres password=postgres"
)


def refresh_users_table(thread_name: str) -> None:
    """Refresh users table with transaction-level advisory lock."""
    print(f"[{thread_name}] Starting...")

    try:
        with psycopg.connect(DB_CONNINFO) as conn:
            with conn.cursor() as cur:
                # Try to acquire transaction-level advisory lock
                print(f"[{thread_name}] Attempting to acquire advisory lock...")
                cur.execute("SELECT pg_try_advisory_xact_lock(hashtext('users'))")
                row = cur.fetchone()
                lock_acquired = row[0] if row else False

                if not lock_acquired:
                    print(
                        f"[{thread_name}] Failed to acquire lock - already held by another process"
                    )
                    return

                print(f"[{thread_name}] Advisory lock acquired!")

                # Insert lock record for visibility
                cur.execute("INSERT INTO exclusive_locks (lock_key) VALUES ('users')")
                print(f"[{thread_name}] Lock record inserted")

                # Delete all existing users (one by one)
                print(f"[{thread_name}] Fetching existing users...")
                cur.execute("SELECT user_id FROM users")
                user_ids = cur.fetchall()
                print(f"[{thread_name}] Deleting {len(user_ids)} users...")

                for (user_id,) in user_ids:
                    cur.execute("DELETE FROM users WHERE user_id = %s", (user_id,))

                print(f"[{thread_name}] All users deleted")

                # Insert 1000 new users (one by one)
                print(f"[{thread_name}] Inserting 1000 new users...")
                for i in range(1, 1001):
                    cur.execute(
                        "INSERT INTO users (email) VALUES (%s)",
                        (f"user{i}@example.com",),
                    )
                    if i % 200 == 0:
                        print(f"[{thread_name}] Inserted {i} users...")

                # Delete lock record before commit
                cur.execute("DELETE FROM exclusive_locks WHERE lock_key = 'users'")
                print(f"[{thread_name}] Lock record deleted")

                conn.commit()
                print(f"[{thread_name}] Committed! (advisory lock auto-released)")

    except Exception as e:
        print(f"[{thread_name}] Error: {e}")


def main() -> None:
    thread_count = 10

    print("=== Exclusive Lock Demo (Transaction-level Advisory Lock) ===")
    print(f"{thread_count} threads will try to refresh the users table simultaneously.")
    print("Lock is acquired via pg_try_advisory_xact_lock, auto-released on commit.\n")

    # Create threads
    threads = [
        threading.Thread(target=refresh_users_table, args=(f"Thread-{i}",))
        for i in range(1, thread_count + 1)
    ]

    # Start all threads simultaneously
    start_time = time.time()
    for t in threads:
        t.start()

    # Wait for all threads to complete
    for t in threads:
        t.join()

    elapsed = time.time() - start_time
    print(f"\n=== Demo completed in {elapsed:.2f} seconds ===")

    # Show final state
    print("\nFinal state of users table:")
    with psycopg.connect(DB_CONNINFO) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM users")
            row = cur.fetchone()
            count = row[0] if row else 0
            print(f"  Total users: {count}")

            cur.execute("SELECT user_id, email FROM users LIMIT 5")
            rows = cur.fetchall()
            print("  First 5 users:")
            for user_id, email in rows:
                print(f"    {user_id}: {email}")

            cur.execute("SELECT COUNT(*) FROM exclusive_locks")
            row = cur.fetchone()
            lock_count = row[0] if row else 0
            print(f"\n  Remaining locks: {lock_count}")


if __name__ == "__main__":
    main()
