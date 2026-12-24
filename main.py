import os
from ZARGOLD_V10_main import app, init_db, start_background

init_db()
start_background()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 8080)),
        debug=False,
        use_reloader=False
    )
