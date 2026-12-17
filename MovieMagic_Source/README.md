# Movie Magic: Smart Movie Ticket Booking System

A beginner-friendly, full-stack cloud web application built with **Python Flask**, **HTML/CSS/JavaScript**, and **AWS Boto3**, designed to run on **Amazon EC2** secured by an **IAM Role**, backed by **Amazon DynamoDB** and **Amazon SNS**.

---

## Repository Structure

```text
MovieMagic/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── movie_detail.html
│   ├── seat_booking.html
│   ├── booking_confirm.html
│   ├── my_bookings.html
│   ├── login.html
│   ├── register.html
│   ├── admin.html
│   └── error.html
├── app.py
├── requirements.txt
├── iam_policy.json
├── .env.example
├── .gitignore
├── README.md
└── DOCUMENTATION.md
```

- All HTML, internal CSS, and minimal JavaScript live inside `templates/` (no `static/` directory or frontend build pipeline).
- All Python backend routes, authentication, CSRF protection, pricing logic, and AWS Boto3 integrations live in the single root-level `app.py` file.

---

## Key Features

- **City-Based Show Discovery & Search**: Filter movies and showtimes by **City** (`New York`, `San Francisco`, `Chicago`, `Austin`, `Seattle`), **Genre**, **Format** (`2D`, `3D`, `IMAX`), or title/cast search, plus personalized **Smart Picks**.
- **Interactive 60-Seat Theater Grid & Auto-Picker**: Visual `A1`–`F10` seat map across Regular, Premium, and VIP Recliner tiers, plus one-click **Auto-Pick** for contiguous center seats.
- **Smart Dynamic Pricing & Crowd Meter**: Automatic Morning Saver (15% off before 12:00 PM), Standard Matinee, and Prime Evening (+15%) pricing paired with live occupancy bars.
- **Concurrency-Safe Reservations**: Uses DynamoDB conditional writes (`ConditionExpression="attribute_exists(showtime_id) AND version = :expected_v"`) to prevent double-booking during busy weekends and big releases.
- **Amazon SNS Confirmation Emails**: Publishes booking confirmation, cancellation, and admin announcements to an Amazon SNS topic (`MovieMagicAlerts`) for confirmed email subscribers.
- **Admin Operations Console**: Manage movies, schedule city showtimes, seed sample catalog items, view bookings/revenue, and broadcast SNS alerts.

---

## Prerequisites

- AWS Account with permissions to create **DynamoDB**, **SNS**, **IAM**, and **EC2** resources (Region: `us-east-1` default)
- **Python 3.10+** and `git`
- Local test run requires AWS credentials (e.g., AWS CLI profile) and the 4 DynamoDB tables; EC2 production deployment uses the **`MovieMagicEC2Role`** IAM instance profile (no access keys stored on the server).

---

## Configuration & Environment Variables

Flask and Gunicorn do **not** read `.env.example` automatically. Copy `.env.example` to `.env`, replace the placeholders, and protect permissions:

```bash
cp .env.example .env
chmod 600 .env
```

Required variables in `.env`:
- `FLASK_SECRET_KEY` — Generate with `python3 -c "import secrets; print(secrets.token_hex(32))"`
- `AWS_REGION` — `us-east-1`
- `DYNAMODB_USERS_TABLE` — `MovieMagic_Users`
- `DYNAMODB_MOVIES_TABLE` — `MovieMagic_Movies`
- `DYNAMODB_SHOWTIMES_TABLE` — `MovieMagic_Showtimes`
- `DYNAMODB_BOOKINGS_TABLE` — `MovieMagic_Bookings`
- `SNS_TOPIC_ARN` — `arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:MovieMagicAlerts`

`app.py` calls `load_dotenv()` for local runs, and the `systemd` unit loads `.env` via `EnvironmentFile=/home/ec2-user/movie-magic/.env`.

---

## Local Run Instructions

```bash
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux / macOS:
source venv/bin/activate

pip install -r requirements.txt
cp .env.example .env
# Edit .env with your FLASK_SECRET_KEY, AWS_REGION, and SNS_TOPIC_ARN

flask --app app init-admin
flask --app app seed-data
python app.py
```

Open `http://127.0.0.1:5000` (and verify `http://127.0.0.1:5000/health`).

---

## EC2 Production Deployment (Gunicorn + systemd)

1. Launch an **Amazon Linux 2023** EC2 instance (`t2.micro` or `t3.micro`) with IAM instance profile **`MovieMagicEC2Role`** (using `iam_policy.json`).
2. Security Group rules: SSH (`22`) from **My IP**, HTTP (`80`) and Custom TCP (`5000`) from **My IP** (or `0.0.0.0/0` for public lab demo).
3. Clone repo on EC2, create `venv`, install `requirements.txt`, configure `.env` (`chmod 600 .env`), and run `flask --app app init-admin` and `flask --app app seed-data`.
4. Run Gunicorn under `systemd` (`/etc/systemd/system/moviemagic.service`):
   ```ini
   ExecStart=/home/ec2-user/movie-magic/venv/bin/gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
   ```
5. Update later with:
   ```bash
   cd /home/ec2-user/movie-magic && git pull && sudo systemctl restart moviemagic
   ```

*(For full step-by-step AWS Management Console instructions, 6 milestones, test matrix, troubleshooting, and cleanup, see [DOCUMENTATION.md](DOCUMENTATION.md) or `MovieMagic_Project_Guide.pdf`.)*

---

## Troubleshooting

- **`AccessDeniedException`**: Ensure `MovieMagicEC2Role` is attached to the EC2 instance and `<AWS_ACCOUNT_ID>` / `<AWS_REGION>` are replaced in `iam_policy.json`.
- **`ResourceNotFoundException`**: Verify all 4 DynamoDB tables exist in `us-east-1` with exact names.
- **SNS emails not received**: Confirm the subscription link sent to your inbox so status changes from *Pending confirmation* to *Confirmed*.
- **Service logs on EC2**: `sudo journalctl -u moviemagic -f`
