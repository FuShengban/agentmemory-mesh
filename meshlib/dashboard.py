"""On-demand local view; never infer another machine's inbound progress."""
from contextlib import closing
import sqlite3
from . import state


def show():
    if not state.DB.exists():
        print("No local sync history")
        return
    with closing(sqlite3.connect(state.DB.as_uri() + "?mode=ro", uri=True)) as db:
        print("source -> local | last attempt UTC | result | seconds | fetched/sent/accepted/conflicts | since | resume")
        for peer, _ in state.jobs():
            row = db.execute("SELECT checked,outcome,elapsed,fetched,sent,accepted,conflicts "
                             "FROM status WHERE peer=?", (peer,)).fetchone()
            pos = db.execute("SELECT since,cursor FROM progress WHERE peer=?", (peer,)).fetchone()
            print(peer, *(row[:3] if row else ["never"]),
                  "/".join(map(str, row[3:])) if row else "-",
                  pos[0] if pos else "-", "yes" if pos and pos[1] else "no", sep=" | ")
            stream = db.execute("SELECT checked,outcome,events,accepted FROM stream WHERE peer=?",
                                (peer,)).fetchone()
            if stream:
                print("  last SSE observation UTC | result | events | accepted:", *stream)
        print("distinct conflicts:", db.execute("SELECT count(*) FROM conflicts").fetchone()[0])
