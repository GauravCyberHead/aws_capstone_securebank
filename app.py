from datetime import datetime, timezone, timedelta
from decimal import Decimal
import uuid
import os
from botocore.exceptions import ClientError
from flask import Flask, render_template, request, redirect, url_for, flash, session, send_file, jsonify
from flask_bcrypt import Bcrypt
import boto3
from boto3.dynamodb.conditions import Key, Attr
import io

app = Flask(__name__)
bcrypt = Bcrypt(app)
app.secret_key = '7f7e91a6d4b3c2e5a10f88293d641c7b5e02a94f8361d7b4e92a01f5c3b82d9a'

REGION = 'us-east-1' 

dynamodb = boto3.resource('dynamodb', region_name=REGION)
sns = boto3.client('sns', region_name=REGION)

users_table = dynamodb.Table("Users")
transactions_table = dynamodb.Table("Transactions")

user_table = users_table
transaction_table = transactions_table

SNS_TOPIC_ARN = 'arn:aws:sns:us-east-1:604665149129:aws_capstone_topic' 

 
def send_notification(subject, message):
    try:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message=message
        )
    except ClientError as e:
        print(f"Error sending notification: {e}")



def role_required(role):
    def wrapper(fn):
        def inner(*args, **kwargs):
            if "role" not in session or session["role"] != role:
                return render_template("error.html"), 403
            return fn(*args, **kwargs)
        inner.__name__ = fn.__name__
        return inner
    return wrapper

def safe_float(value):
    try:
        return float(value)
    except:
        return None


def scan_all(table, **kwargs):
    items = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))

    while "LastEvaluatedKey" in response:
        response = table.scan(
            ExclusiveStartKey=response["LastEvaluatedKey"],
            **kwargs
        )
        items.extend(response.get("Items", []))

    return items


def system_overview_metrics(user_table):
    users = scan_all(
        user_table,
        ProjectionExpression="balance"
    )

    total_balance = sum(float(u.get("balance", 0)) for u in users)

    return {
        "total_users": len(users),
        "total_balance": round(total_balance, 2),
    }


def transaction_volume_last_30_days(transaction_table):
    since = datetime.now(timezone.utc) - timedelta(days=30)

    txs = scan_all(
        transaction_table,
        FilterExpression=Attr("created_at").gte(since.isoformat())
    )

    txs = sorted(
        txs,
        key=lambda x: x.get("created_at", ""),
        reverse=True
    )[:50]

    flagged = []

    for t in txs:
        score = int(t.get("risk_score", 0))
        if score < 40:
            continue

        risk_level = "high" if score >= 80 else "medium"

        created = t.get("created_at")
        try:
            timestamp = datetime.fromisoformat(created).strftime("%Y-%m-%d %H:%M")
        except:
            timestamp = "—"

        flagged.append({
            "email": t.get("email", "—"),
            "type": t.get("type", "—"),
            "amount": round(float(t.get("amount", 0)), 2),
            "timestamp": timestamp,
            "risk": risk_level,
            "risk_score": score
        })

    return {
        "high_risk_count": len([f for f in flagged if f["risk"] == "high"]),
        "flagged": flagged
    }


def deposit_vs_withdraw_trend(transaction_table):
    since = datetime.now(timezone.utc) - timedelta(days=7)

    txs = scan_all(
        transaction_table,
        FilterExpression=Attr("created_at").gte(since.isoformat())
    )

    days = {}

    for t in txs:
        try:
            ts = datetime.fromisoformat(t.get("created_at"))
        except:
            continue

        day = ts.strftime("%a")

        if day not in days:
            days[day] = {"deposit": 0.0, "withdraw": 0.0}

        amount = float(t.get("amount", 0))

        if t.get("type") == "deposit":
            days[day]["deposit"] += amount
        elif t.get("type") == "withdraw":
            days[day]["withdraw"] += amount

    ordered_days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

    return {
        "labels": ordered_days,
        "deposits": [
            round(days.get(d, {}).get("deposit", 0), 2)
            for d in ordered_days
        ],
        "withdrawals": [
            round(days.get(d, {}).get("withdraw", 0), 2)
            for d in ordered_days
        ]
    }


def fd_portfolio_health(user_table):
    users = scan_all(
        user_table,
        ProjectionExpression="fds"
    )

    fds = []
    for u in users:
        fds.extend(u.get("fds", []))

    active = [f for f in fds if f.get("status") == "active"]

    return {
        "total_principal": round(
            sum(float(f.get("principal", 0)) for f in active), 2
        ),
        "active_fds": len(active)
    }


def loan_portfolio_summary(user_table):
    users = scan_all(
        user_table,
        ProjectionExpression="loans"
    )

    loans = []
    for u in users:
        loans.extend(u.get("loans", []))

    active = [l for l in loans if l.get("status") == "active"]
    exposure = sum(float(l.get("amount", 0)) for l in active)

    return {
        "active_loans": len(active),
        "exposure_ratio": round(exposure, 2)
    }


def top_customers_by_balance(user_table):
    users = scan_all(
        user_table,
        ProjectionExpression="email, balance"
    )

    users = sorted(
        users,
        key=lambda x: float(x.get("balance", 0)),
        reverse=True
    )[:5]

    return [
        {
            "email": u.get("email", "—"),
            "balance": round(float(u.get("balance", 0)), 2)
        }
        for u in users
    ]

@app.route("/admin/dashboard") 
@role_required("admin")
def admin_dashboard():
    return render_template(
        "admin_dashboard.html",
        overview=system_overview_metrics(users_table),
        transactions_30d=transaction_volume_last_30_days(transactions_table),
        fd_health=fd_portfolio_health(users_table),
        loan_summary=loan_portfolio_summary(users_table)
    )

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/signup", methods=["GET", "POST"])
def signup():
    if request.method == "POST":
        email = request.form.get("email", "").lower()
        password = request.form.get("password", "")
        if not email or not password:
            flash("Invalid input")
            return redirect(url_for("signup"))

        existing_user = user_table.get_item(Key={'email': email}).get('Item')
        if existing_user:
            flash("User exists")
            return redirect(url_for("signup"))

        user_table.put_item(
            Item={
                "email": email,
                "password": bcrypt.generate_password_hash(password).decode(),
                "role": "user",
                "status": "active",
                "balance": 0,
                "created_at": datetime.now(timezone.utc).isoformat()
            }
        )
        send_notification(
        	subject="New Account created",
        	message=f"A new User account has been created.\n\nEmail: {email}"
        )
        return redirect(url_for("login"))

    return render_template("signup.html")

@app.route("/admin/register", methods=["POST"])
def admin_register():
    email = request.form.get("email", "").lower()
    password = request.form.get("password", "")
    response = user_table.get_item(Key={"email": email})
    if response.get("Item"):
        flash("User already exists")
        return redirect(url_for("admin_login"))

    hashed_pw = bcrypt.generate_password_hash(password).decode('utf-8')
    user_table.put_item(
        Item={
            "email": email,
            "password": hashed_pw,
            "role": "admin",
            "status": "active",
            "balance": 0
        }
    )
    send_notification(
        subject="New Admin Provisioned",
        message=f"A new admin account has been created.\n\nEmail: {email}"
    )
    flash("Admin registered successfully! Please login.")
    return redirect(url_for("admin_login"))


@app.route("/deposit", methods=["GET", "POST"])
@role_required("user")
def deposit():
    email = session.get("email")
    if request.method == "POST":
        try:
            amount = Decimal(request.form.get("amount", "0"))
        except:
            amount = Decimal("0")

        if not amount or amount <= 0:
            flash("Invalid amount")
            return redirect(url_for("deposit"))

        user_table.update_item(
            Key={"email": email},
            UpdateExpression="ADD balance :amt",
            ExpressionAttributeValues={":amt": amount}
        )

        transaction_table.put_item(
            Item={
                "tx_id": f"tx_{int(datetime.now().timestamp())}",
                "email": email,
                "type": "deposit",
                "amount": amount,
                "risk_score": 10,
                "created_at": datetime.now(timezone.utc).isoformat()
            }
        )
        send_notification(
        	subject=f"User : {email} Deposit",
        	message=f"User {email} have successfully deposited : Rs. {amount}"
        )
        flash(f"Successfully deposited ₹{amount}")
        return redirect(url_for("home"))

    user = user_table.get_item(Key={"email": email}).get("Item")
    return render_template("deposit.html", user=user)


@app.route("/withdraw", methods=["GET", "POST"])
@role_required("user")
def withdraw():
    email = session.get("email")
    user_response = user_table.get_item(Key={"email": email})
    user = user_response.get("Item")

    if request.method == "POST":
        try:
            amount = Decimal(request.form.get("amount", "0"))
        except:
            amount = Decimal("0")

        if not amount or amount <= 0 or amount > user.get("balance", 0):
            flash("Invalid amount or insufficient funds")
            return redirect(url_for("withdraw"))

        current_balance = user.get("balance", 0)
        ratio = amount / current_balance if current_balance > 0 else 1
        risk_score = 85 if ratio >= 0.7 else (50 if ratio >= 0.4 else 10)

        user_table.update_item(
            Key={"email": email},
            UpdateExpression="ADD balance :val",
            ExpressionAttributeValues={":val": -amount}
        )

        transaction_table.put_item(
            Item={
                "tx_id": f"tx_{int(datetime.now().timestamp())}",
                "email": email,
                "type": "withdraw",
                "amount": amount,
                "risk_score": risk_score,
                "created_at": datetime.now(timezone.utc).isoformat()
            }
        )
        send_notification(
        	subject=f"User : {email} Withdraw",
        	message=f"User {email} have successfully Withdrawed : Rs. {amount}"
        )
        flash(f"Successfully withdrew ₹{amount}")
        return redirect(url_for("home"))

    return render_template("withdraw.html", user=user)


@app.route("/admin/user/toggle/<email>")
@role_required("admin")
def toggle_user_access(email):
    response = user_table.get_item(Key={"email": email})
    user = response.get("Item")

    if not user:
        flash("User not found")
        return redirect(url_for("admin_users"))

    new_status = "disabled" if user.get("status", "active") == "active" else "active"

    user_table.update_item(
        Key={"email": email},
        UpdateExpression="SET #s = :val",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":val": new_status}
    )
    send_notification(
        	subject=f" User Status Details",
        	message=f"User {email} his status is : {new_status}"
     )
    flash(f"User {email} is now {new_status}")
    return redirect(url_for("admin_users"))


@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("index"))

@app.route("/admin/users")
@role_required("admin")
def admin_users():
    response = user_table.scan(
        FilterExpression=Attr("role").eq("user")
    )
    users = response.get('Items', [])
    return render_template("user_details.html", users=users)


@app.route("/transactions")
@role_required("user")
def transactions():
    email = session.get("email")
    tx_response = transaction_table.query(
        KeyConditionExpression=Key('email').eq(email),
        ScanIndexForward=False
    )
    raw_transactions = tx_response.get('Items', [])
    transactions = []

    for t in raw_transactions:
        created_at_str = t.get("created_at")
        if created_at_str:
            try:
                dt_obj = datetime.fromisoformat(created_at_str)
                t["timestamp"] = dt_obj.strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                t["timestamp"] = created_at_str
        else:
            t["timestamp"] = "—"
        transactions.append(t)

    user_data = user_table.get_item(Key={"email": email}).get("Item")
    return render_template("transactions.html", transactions=transactions, user=user_data)


@app.route("/home")
@role_required("user")
def home():
    email = session.get("email")
    response = user_table.get_item(Key={"email": email})
    user = response.get("Item")

    if not user:
        session.clear()
        return redirect(url_for("login"))

    return render_template("home.html", user=user)


@app.route("/admin/login", methods=["GET", "POST"])
def admin_login():
    if request.method == "POST":
        email = request.form.get("email", "").lower()
        password = request.form.get("password", "")
        response = user_table.get_item(Key={'email': email})
        admin = response.get('Item')

        if admin and admin.get("role") == "admin" and bcrypt.check_password_hash(admin["password"], password):
            session.clear()
            session["email"] = admin["email"]
            session["role"] = "admin"
            return redirect(url_for("admin_dashboard"))

        flash("Invalid admin credentials")

    return render_template("admin_login.html")


@app.route("/loan")
@role_required("user")
def loan_dashboard():
    email = session.get("email")
    response = user_table.get_item(Key={'email': email})
    user = response.get('Item')
    loans = user.get('loans', []) if user else []
    return render_template("loan_dashboard.html", loans=loans, user=user)


@app.route("/fd")
@role_required("user")
def fd_dashboard():
    email = session.get("email")
    response = user_table.get_item(Key={'email': email})
    user = response.get('Item')
    fds = user.get('fds', []) if user else []
    return render_template("fd_dashboard.html", fds=fds, user=user)


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        email = request.form.get("email", "").lower()
        password = request.form.get("password", "")

        response = user_table.get_item(Key={"email": email})
        user = response.get("Item")

        if user and bcrypt.check_password_hash(user["password"], password):

            if user.get("status") == "disabled":
                flash("CRITICAL: Your account has been suspended.", "error")
                return render_template("login.html")

            # ✅ SESSION SETUP
            session.clear()
            session["email"] = user["email"]
            session["role"] = user["role"]

            # ✅ SEND NOTIFICATION ONLY ON SUCCESS
            send_notification(
                subject=f"User Login Successful: {email}",
                message=f"""
User Email : {email}
Role       : {user['role']}
Status     : SUCCESS
System     : SecureBank
"""
            )

            return redirect(
                url_for("admin_dashboard" if user["role"] == "admin" else "home")
            )


        flash("Invalid credentials", "error")
        return render_template("login.html")

    return render_template("login.html")

@app.route("/unc", methods=["GET"])
def under_construction_page():
    return render_template(
        "unc.html",
        year=datetime.now().year
    )
    
@app.route("/admin/api/analytics")
@role_required("admin")
def admin_api_analytics():
    # ---- EXISTING LOGIC (UNCHANGED) ----
    liquidity = deposit_vs_withdraw_trend(transactions_table)
    tx_30d = transaction_volume_last_30_days(transactions_table)

    safe = len([t for t in tx_30d["flagged"] if t["risk"] == "medium"])
    warning = 0
    critical = len([t for t in tx_30d["flagged"] if t["risk"] == "high"])

    # ---- NEW LOGIC: FETCH ALL TRANSACTIONS ----
    all_tx_response = transactions_table.scan()
    raw_transactions = all_tx_response.get("Items", [])

    all_transactions = []

    for t in raw_transactions:
        created = t.get("created_at")
        try:
            timestamp = datetime.fromisoformat(created).strftime("%Y-%m-%d %H:%M:%S")
        except:
            timestamp = "—"

        score = int(t.get("risk_score", 0))
        if score >= 80:
            risk = "high"
        elif score >= 40:
            risk = "medium"
        else:
            risk = "safe"

        all_transactions.append({
            "email": t.get("email", "—"),
            "type": t.get("type", "—"),
            "amount": round(float(t.get("amount", 0)), 2),
            "timestamp": timestamp,
            "risk": risk,
            "risk_score": score
        })

    # Sort newest first
    all_transactions.sort(
        key=lambda x: x["timestamp"],
        reverse=True
    )

    # ---- FINAL RESPONSE ----
    return jsonify({
        "liquidity": {
            "labels": liquidity.get("labels", []),
            "values": liquidity.get("deposits", [])
        },
        "risk": {
            "safe": safe,
            "warning": warning,
            "critical": critical
        },
        "transactions": all_transactions[:100]  # UI safety limit
    })

@app.route("/under-construction")
@role_required("user")
def under_construction():
    response = user_table.get_item(
        Key={"email": session.get("email")},
        ProjectionExpression="email"
    )
    user = response.get("Item")
    return render_template("error.html", user=user, feature="Module")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
