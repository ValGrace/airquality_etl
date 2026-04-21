from flask import Flask

app = Flask(__name__)

@app.route("/")
def run_app():
    return "<p>weather api</p>"