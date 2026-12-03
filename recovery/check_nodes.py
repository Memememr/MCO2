from common import make_pymysql_factory, ALL_NODES

factory = make_pymysql_factory()
for node in ALL_NODES:
    conn = factory(node)
    conn.execute("SHOW COLUMNS FROM replication_log")
    cols = [r[0] for r in conn.fetchall()]
    conn.execute("SHOW CREATE TABLE train_services")
    print(conn.fetchall()[0][1], "\n")
    conn.close()
    print(node, len(cols), cols)