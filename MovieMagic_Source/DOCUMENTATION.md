# Movie Magic: Cloud-Based Movie Ticket Booking System — Project Implementation Guide

---

## 1. Project Overview, Problem Statement & Objectives

### 1.1 Problem Statement
Traditional movie ticket booking often means long queues, limited visibility into real-time seat availability, race conditions during busy weekends and big releases, and no clear confirmation of what was booked. Moviegoers need a fast, reliable way to find shows in their city, choose seats, and receive instant confirmation.

### 1.2 Solution Overview
**Movie Magic** is a beginner-friendly, full-stack cloud web application built with **Python Flask**, responsive server-rendered **HTML/CSS/JavaScript**, and **AWS Boto3**, hosted on **Amazon EC2** with an **AWS IAM Role**, **Amazon DynamoDB**, and **Amazon SNS**.

### 1.3 Key Objectives & Targeted AWS Skills
- **City-Based Discovery & Smart Search**: Filter movies and showtimes by city (`New York`, `San Francisco`, `Chicago`, `Austin`, `Seattle`), genre, format (`2D`, `3D`, `IMAX`), or title/cast.
- **Interactive 60-Seat Selection & Auto-Picker**: Visual seat grid (`A1`–`F10`) across Regular, Premium, and VIP Recliner tiers, plus one-click contiguous center-seat Auto-Pick.
- **Dynamic Pricing & Live Crowd Meter**: Automatic Morning Saver (15% off before 12:00 PM), Standard Matinee, and Prime Evening (+15%) pricing with occupancy bars.
- **Concurrency-Safe Booking in Amazon DynamoDB**: Optimistic locking (`ConditionExpression="attribute_exists(showtime_id) AND version = :expected_v"`) prevents two moviegoers from double-booking the same seat.
- **Instant Confirmation via Amazon SNS**: Publishes booking confirmations, cancellations, and admin announcements to an SNS topic (`MovieMagicAlerts`) for confirmed email subscribers.
- **Zero-Hardcoded-Credentials Cloud Security**: Runs on Amazon EC2 using an **IAM Instance Profile** (`MovieMagicEC2Role`) with least-privilege permissions.

### 1.4 Assumptions & Service Limitations
- **Default Region**: `us-east-1` (N. Virginia), configurable via `AWS_REGION`.
- **Resource Tagging**: All supported AWS resources are tagged with `Project = MovieMagic`.
- **Lab HTTP vs. Production HTTPS**: For beginner student labs, Gunicorn binds on port `5000` over HTTP (restricted to **My IP** where possible). Production deployments must place **Nginx + TLS/HTTPS (Let's Encrypt)** in front of `127.0.0.1:5000` and set `SESSION_COOKIE_SECURE=true`.
- **SNS Email Behavior & Limits**:
  - An Amazon SNS **Topic** fans out messages to *all* confirmed subscribers on that topic. To protect customer privacy, `app.py` never broadcasts passwords, phone numbers, or sensitive PII—only the booking reference, movie, city/theater, showtime, seats, and status.
  - Per official AWS SNS documentation, `Publish` `Subject` must be strictly **less than 100 characters** (99 characters max, sanitized of line breaks/control characters in `app.py`), and standard email-compatible topics are capped at **256 KiB** per message.
  - Clicking **Confirm Booking** calls `sns.publish()`, which queues delivery; email delivery only occurs for subscribers whose subscription status is **Confirmed** (not *Pending confirmation*).
- **Cost Notice**: AWS services used here (DynamoDB On-Demand, SNS Email, `t2.micro`/`t3.micro` EC2) are low-cost for student labs, **not guaranteed free**. Always monitor AWS Billing and complete **Milestone 6 cleanup** after collecting your evidence.

---

## 2. Requirement-to-Feature & AWS Service Mapping

| Requirement from Problem Statement | Implemented Application Feature | AWS Service / Technology |
|---|---|---|
| Register & authenticate users securely | Customer registration (with preferred city & genre), PBKDF2/scrypt password hashing, CSRF protection, HTTPOnly sessions | **Flask + Werkzeug + `MovieMagic_Users`** |
| Search movies & find shows in user's city | Keyword/cast search, City filter, Genre & Format filters, Smart Picks | **`MovieMagic_Movies` + `MovieMagic_Showtimes`** |
| Select seats & prevent weekend/big-release double-booking | 60-seat visual grid, Auto-Picker, conditional DynamoDB `update_item` with `version` lock | **Amazon DynamoDB** (Conditional Writes) |
| Store every booking securely | Atomic booking record creation (`attribute_not_exists(booking_id)`), printable e-ticket, self-service cancellation | **Amazon DynamoDB** (`MovieMagic_Bookings`) |
| Send confirmation email on booking | Publishes booking confirmation/cancellation details via Boto3 SNS client | **Amazon SNS** (`MovieMagicAlerts`) |
| Host cloud app on EC2 with IAM role | Gunicorn + `systemd` service on Amazon Linux 2023 EC2 using `MovieMagicEC2Role` | **Amazon EC2 + AWS IAM** |

---

## 3. System Architecture & Request Flow

```mermaid
flowchart LR
    User["Moviegoer / Admin Browser"] -->|"HTTP :5000 (Lab) or HTTPS :443 (Nginx)"| EC2["Amazon EC2 (Amazon Linux 2023)\nGunicorn + Flask app.py"]
    EC2 -->|"IMDSv2 Temporary Credentials"| IAM["AWS IAM Instance Profile\n(MovieMagicEC2Role + MovieMagicAppPolicy)"]
    EC2 -->|"Boto3 DynamoDB (Scan / Get / Put / Conditional Update)"| DDB["Amazon DynamoDB (4 Tables)\nUsers, Movies, Showtimes, Bookings"]
    EC2 -->|"Boto3 SNS Publish"| SNS["Amazon SNS Topic\n(MovieMagicAlerts)"]
    SNS -->|"Email Fan-Out"| Sub["Confirmed Email Subscribers"]
```

### End-to-End Request & Data Flow
1. **Browse & Filter (`/`)**: `app.py` executes paginated DynamoDB `Scan` calls (`scan_all` handling `LastEvaluatedKey`) on `MovieMagic_Movies` and `MovieMagic_Showtimes`, filters by search query, **city**, genre, and format, and highlights **Smart Picks**.
2. **Choose Showtime & Seats (`/movies/<movie_id>`, `/showtimes/<showtime_id>/seats`)**: Displays city-filtered showtimes with live crowd occupancy bars and dynamic time-of-day pricing. Logged-in users select up to 8 seats manually or via **Auto-Pick**.
3. **Atomic Booking (`POST /bookings/create`)**:
   - Validates CSRF token and seat IDs (`A1`–`F10`).
   - Reads `MovieMagic_Showtimes`, checks for seat conflicts, and runs conditional `update_item` (`ConditionExpression="attribute_exists(showtime_id) AND version = :expected_v"`). If another user booked concurrently, DynamoDB raises `ConditionalCheckFailedException` and the user sees a conflict warning without double-booking.
   - Writes the booking into `MovieMagic_Bookings` (`ConditionExpression="attribute_not_exists(booking_id)"`).
   - Calls `sns.publish()` on `SNS_TOPIC_ARN` (if enabled) and redirects to the e-ticket (`/bookings/<booking_id>`).
4. **Cancellation (`POST /bookings/<booking_id>/cancel`)**: Verifies ownership, atomically transitions `booking_status` from `CONFIRMED` to `CANCELLED` first (preventing double-release races), releases seats back to `MovieMagic_Showtimes` with optimistic locking retries, and publishes an SNS cancellation notice.

---

## 4. Logical DynamoDB Database Design

All four tables run in **On-demand** capacity mode in `us-east-1`. Numeric currency and version values use `decimal.Decimal` in Python.

| # | Table Name | Partition Key | Type | Access Patterns |
|---|---|---|---|---|
| 1 | `MovieMagic_Users` | `email` | `S` | `GetItem` by `email` (login), conditional `PutItem` (`attribute_not_exists(email)` on register), `UpdateItem` (preferences) |
| 2 | `MovieMagic_Movies` | `movie_id` | `S` | Paginated `Scan` (catalog/admin), `GetItem` by `movie_id`, `PutItem` / `DeleteItem` (admin) |
| 3 | `MovieMagic_Showtimes` | `showtime_id` | `S` | Paginated `Scan` with `Attr("movie_id").eq(...)`, `GetItem`, conditional `UpdateItem` on `version` |
| 4 | `MovieMagic_Bookings` | `booking_id` | `S` | `GetItem` by `booking_id`, paginated `Scan` with `Attr("user_email").eq(...)`, conditional `PutItem`/`UpdateItem` |

### Sample Records
- **`MovieMagic_Users`**: `{"email": "alex@example.com", "user_id": "8e1c2f7a-...", "name": "Alex Rivera", "password_hash": "scrypt:...", "role": "customer", "favorite_genre": "Sci-Fi", "city": "New York", "phone": "+1 555-0100", "created_at": "2026-12-16T09:30:00Z"}`
- **`MovieMagic_Movies`**: `{"movie_id": "mov-starlight-odyssey", "title": "Starlight Odyssey", "genre": "Sci-Fi", "language": "English", "duration_mins": 148, "rating": "PG-13", "imdb_score": "8.9", "status": "NOW_SHOWING", "base_price": 14.00, "poster_theme": "nebula"}`
- **`MovieMagic_Showtimes`**: `{"showtime_id": "show-starlight-1030", "movie_id": "mov-starlight-odyssey", "movie_title": "Starlight Odyssey", "city": "New York", "theater_name": "Movie Magic Grand IMAX", "screen_name": "Screen 1 - Laser IMAX", "show_date": "2026-12-16", "show_time": "10:30", "format_name": "IMAX", "base_price": 14.00, "booked_seats": ["D4", "D5"], "version": 1}`
- **`MovieMagic_Bookings`**: `{"booking_id": "MM-20261216-A1B2C3", "user_email": "alex@example.com", "user_name": "Alex Rivera", "showtime_id": "show-starlight-1030", "movie_title": "Starlight Odyssey", "city": "New York", "theater_name": "Movie Magic Grand IMAX", "seats": ["C5", "C6"], "seat_count": 2, "total_amount": 42.30, "booking_status": "CONFIRMED"}`

---

## 5. Least-Privilege IAM Policy & Trust Relationship

File `iam_policy.json` grants access **only** to the four `MovieMagic_*` tables and the `MovieMagicAlerts` SNS topic. Replace `<AWS_REGION>` (e.g., `us-east-1`) and `<AWS_ACCOUNT_ID>` (your 12-digit AWS Account ID) before creating the policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "MovieMagicDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:DescribeTable",
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Scan",
        "dynamodb:Query"
      ],
      "Resource": [
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Users",
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Movies",
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Showtimes",
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Bookings"
      ]
    },
    {
      "Sid": "MovieMagicSNSPublish",
      "Effect": "Allow",
      "Action": ["sns:Publish"],
      "Resource": "arn:aws:sns:<AWS_REGION>:<AWS_ACCOUNT_ID>:MovieMagicAlerts"
    }
  ]
}
```

**EC2 Trust Relationship** (automatically configured when selecting **AWS service -> EC2** in the IAM Console, which also creates the matching **Instance Profile**):
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "ec2.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
```
*(Note: The AWS user launching the EC2 instance needs `ec2:RunInstances` and `iam:PassRole` permissions to attach `MovieMagicEC2Role`.)*

---

## 6. Six-Milestone Implementation & Deployment Guide

> **Prerequisites Check:** Confirm you have an AWS account, a terminal (`PowerShell`, `Terminal`, or `bash`), Git installed locally, and the downloaded `MovieMagic_Source.zip` file.

---

### Milestone 1: AWS Infrastructure Setup

**Objective:** Create the 4 DynamoDB tables, the Amazon SNS topic with a confirmed email subscription, the least-privilege IAM policy/role, and the EC2 security group in `us-east-1`.

1. **Create DynamoDB Tables (`us-east-1`)**
   - Sign in to the **AWS Management Console** and verify the top-right Region is **`us-east-1`**.
   - Open **DynamoDB** -> **Tables** -> **Create table** and create these 4 tables using **Customize settings -> On-demand** and Tag `Project = MovieMagic`:
     1. `MovieMagic_Users` — Partition key: `email` (`String`)
     2. `MovieMagic_Movies` — Partition key: `movie_id` (`String`)
     3. `MovieMagic_Showtimes` — Partition key: `showtime_id` (`String`)
     4. `MovieMagic_Bookings` — Partition key: `booking_id` (`String`)
   - **Expected Output:** All 4 tables show status **Active**.

2. **Create Amazon SNS Topic & Confirm Email Subscription**
   - Open **Amazon SNS** in `us-east-1` -> **Topics** -> **Create topic**.
   - Type: **Standard**, Name: `MovieMagicAlerts`, Tag `Project = MovieMagic` -> **Create topic**.
   - Copy the **Topic ARN** (`arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:MovieMagicAlerts`).
   - Click **Create subscription** -> Protocol: **Email**, Endpoint: `<your-test-email@example.com>` -> **Create subscription**.
   - Open your email inbox, find the message from **AWS Notifications**, and click **Confirm subscription**.
   - **Expected Output:** Subscription status changes from *Pending confirmation* to **Confirmed**.

3. **Create Least-Privilege IAM Policy & EC2 Role**
   - Open **IAM** -> **Policies** -> **Create policy** -> **JSON**.
   - Paste `iam_policy.json`, replacing `<AWS_REGION>` with `us-east-1` and `<AWS_ACCOUNT_ID>` with your 12-digit AWS Account ID.
   - Name the policy `MovieMagicAppPolicy`, add tag `Project = MovieMagic`, and click **Create policy**.
   - Open **IAM** -> **Roles** -> **Create role** -> Trusted entity: **AWS service**, Use case: **EC2** -> **Next**.
   - Attach `MovieMagicAppPolicy` -> **Next** -> Role name: `MovieMagicEC2Role` -> **Create role**.
   - **Expected Output:** Role `MovieMagicEC2Role` exists with `MovieMagicAppPolicy` attached and `ec2.amazonaws.com` trust policy.

**Milestone 1 Verification Checklist & Evidence:**
- [ ] Screenshot of **DynamoDB Tables** showing all 4 `MovieMagic_*` tables **Active**.
- [ ] Screenshot of **Amazon SNS Subscription** showing status **Confirmed**.
- [ ] Screenshot of **IAM Role** `MovieMagicEC2Role` showing `MovieMagicAppPolicy` attached.

---

### Milestone 2: Source Code & GitHub Setup

**Objective:** Extract `MovieMagic_Source.zip`, understand the repository layout, and push the project cleanly to GitHub without secrets.

1. **Extract `MovieMagic_Source.zip` locally**
   - Unzip `MovieMagic_Source.zip` into a local folder (e.g., `MovieMagic/`).
   - Verify `app.py`, `requirements.txt`, `.env.example`, `.gitignore`, `iam_policy.json`, `README.md`, `DOCUMENTATION.md`, and `templates/` (10 HTML files) are directly at the root of that folder.
2. **Create a GitHub Repository**
   - Sign in to GitHub and click **New repository** -> Name: `movie-magic-aws` -> Choose **Public** or **Private** -> **Create repository** (do not initialize with a conflicting README).
3. **Push Source Code via Git CLI**
   ```bash
   cd path/to/MovieMagic
   git init
   git branch -M main
   git add .
   git status   # Confirm .env, venv/, and *.pem are NOT listed!
   git commit -m "Initial Movie Magic Flask + AWS application"
   git remote add origin https://github.com/<YOUR_USERNAME>/movie-magic-aws.git
   git push -u origin main
   ```
   - **Private Repository Authentication Note:** Never put a GitHub Personal Access Token (PAT) inside the clone URL (e.g., `https://TOKEN@github.com/...`). Use SSH keys (`ssh-keygen` + GitHub SSH settings) or a fine-grained PAT entered securely at the password prompt / stored via `git config --global credential.helper store` (on your private workstation) or GitHub CLI (`gh auth login`).
   - **Expected Output:** `git push` completes cleanly and `app.py` + `templates/` appear at the root of your GitHub repository.

**Milestone 2 Verification Checklist & Evidence:**
- [ ] Screenshot of your GitHub repository showing `app.py` and `templates/` at the root and no `.env` or `.pem` secrets committed.

---

### Milestone 3: Cloud Environment Configuration (Amazon EC2)

**Objective:** Launch an EC2 instance with `MovieMagicEC2Role`, connect via SSH, clone the repo, install dependencies, and configure `.env`.

1. **Launch EC2 Instance (`us-east-1`)**
   - Open **EC2** -> **Instances** -> **Launch instances**.
   - **Name:** `MovieMagic-Server` | **Tag:** `Project = MovieMagic`.
   - **AMI:** Amazon Linux 2023 AMI (64-bit x86).
   - **Instance type:** `t2.micro` or `t3.micro`.
   - **Key pair:** Create/select `MovieMagicKey.pem` (keep it safely on your computer; `chmod 400 MovieMagicKey.pem` on Linux/macOS).
   - **Network settings -> Create security group (`MovieMagic-SG`):**
     - **SSH (TCP 22):** Source = **My IP**
     - **Custom TCP (5000):** Source = **My IP** (recommended for private student lab testing; use `0.0.0.0/0` only temporarily if demonstrating to classmates)
     - **HTTP (TCP 80):** Source = **My IP** or **0.0.0.0/0** (needed if adding Nginx reverse proxy)
   - **Advanced details -> IAM instance profile:** Select **`MovieMagicEC2Role`**.
   - Click **Launch instance**, wait until status is **Running** (`2/2 checks passed`), and copy the **Public IPv4 address**.

2. **Connect via SSH & Retrieve Code**
   ```bash
   ssh -i /path/to/MovieMagicKey.pem ec2-user@<EC2_PUBLIC_IP>
   ```
   On the EC2 instance:
   ```bash
   sudo dnf update -y
   sudo dnf install -y git python3 python3-pip
   git clone https://github.com/<YOUR_USERNAME>/movie-magic-aws.git /home/ec2-user/movie-magic
   cd /home/ec2-user/movie-magic
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

3. **Configure Environment Variables (`.env`)**
   *(Flask and Gunicorn do NOT automatically load `.env.example`.)*
   ```bash
   cp .env.example .env
   python3 -c "import secrets; print(secrets.token_hex(32))"
   nano .env
   ```
   Update these values in `.env`:
   ```ini
   FLASK_SECRET_KEY=<PASTE_GENERATED_64_HEX_KEY>
   AWS_REGION=us-east-1
   SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:MovieMagicAlerts
   ```
   Restrict file permissions:
   ```bash
   chmod 600 .env
   ```
   - **Expected Output:** `pip install` completes without errors and `.env` is readable only by `ec2-user` (`-rw-------`).

**Milestone 3 Verification Checklist & Evidence:**
- [ ] Screenshot of EC2 Instance Details showing **IAM Role: `MovieMagicEC2Role`** and **Running** state.

---

### Milestone 4: Application Deployment & AWS Integration

**Objective:** Initialize the admin account, seed sample catalog data into DynamoDB, configure Gunicorn + `systemd`, and verify `/health`.

1. **Initialize Admin User & Seed Sample Catalog**
   ```bash
   cd /home/ec2-user/movie-magic
   source venv/bin/activate
   flask --app app init-admin
   flask --app app seed-data
   ```
   - **Expected Output:** `Administrator account ready for ...` and `Seed complete: added 6 movie(s) and 7 showtime(s).`

2. **Create and Start `systemd` Service for Gunicorn**
   ```bash
   sudo tee /etc/systemd/system/moviemagic.service > /dev/null <<'EOF'
   [Unit]
   Description=Movie Magic Flask Application (Gunicorn)
   After=network.target

   [Service]
   User=ec2-user
   Group=ec2-user
   WorkingDirectory=/home/ec2-user/movie-magic
   EnvironmentFile=/home/ec2-user/movie-magic/.env
   ExecStart=/home/ec2-user/movie-magic/venv/bin/gunicorn --workers 3 --bind 0.0.0.0:5000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   EOF

   sudo systemctl daemon-reload
   sudo systemctl enable moviemagic
   sudo systemctl start moviemagic
   sudo systemctl status moviemagic
   ```
   - **Expected Output:** `Active: active (running)` with 3 Gunicorn worker processes.

3. **Verify Live Endpoint & Health Check**
   - Open `http://<EC2_PUBLIC_IP>:5000/health` in your browser.
   - **Expected Output:** HTTP `200` JSON: `{"app": "movie-magic", "status": "ok", "dynamodb_status": "ok", "sns_configured": true, ...}`.
   - Open `http://<EC2_PUBLIC_IP>:5000` to view the Movie Magic catalog.

4. **Future Updates (`git pull`) & Optional Production HTTPS**
   - To deploy code updates later:
     ```bash
     cd /home/ec2-user/movie-magic
     git pull origin main
     sudo systemctl restart moviemagic
     ```
   - For production HTTPS (port `443`), configure Nginx to proxy `https://your-domain` -> `http://127.0.0.1:5000` with Let's Encrypt TLS and set `SESSION_COOKIE_SECURE=true` in `.env` (`app.py` already configures `ProxyFix`).

**Milestone 4 Verification Checklist & Evidence:**
- [ ] Screenshot of `sudo systemctl status moviemagic` showing `active (running)`.
- [ ] Screenshot of `http://<EC2_PUBLIC_IP>:5000/health` returning `"dynamodb_status": "ok"`.

---

### Milestone 5: Functional Workflows & Test Case Matrix

**Objective:** Validate every user role, booking workflow, concurrency guard, and SNS email notification using synthetic test data.

#### Test Case Matrix

| ID | Scenario | Steps | Expected Result |
|---|---|---|---|
| TC-01 | Health & IAM Check | Visit `GET /health` | HTTP `200`, `"dynamodb_status": "ok"`, `"sns_configured": true` |
| TC-02 | Customer Registration | Register `alex@example.com` on `/register` with city `New York`, genre `Sci-Fi` | Saved in `MovieMagic_Users` with hashed password; duplicate email blocked |
| TC-03 | Invalid Login | Submit wrong password on `/login` | Warning flash displayed; unauthenticated |
| TC-04 | City & Keyword Search | Filter `/` by City `New York`, Format `IMAX`, or search `Starlight` | Only matching New York / IMAX movies and showtime counts appear |
| TC-05 | Smart Auto-Pick & Booking | Open `/showtimes/<id>/seats`, click **Auto-Pick** (2 seats), check SNS box, submit | Optimistic lock increments `version`; booking saved in `MovieMagic_Bookings`; e-ticket rendered; SNS publish `sent`; confirmation email received |
| TC-06 | Concurrent Double-Booking Guard | Two browser tabs open same showtime and submit overlapping seat `D5` | First succeeds; second gets conflict message (`ConditionalCheckFailedException`) |
| TC-07 | Booking Cancellation | Click **Cancel Booking** on `/my-bookings` | `booking_status` becomes `CANCELLED`, seats return to available pool, SNS alert sent |
| TC-08 | Role Authorization | Visit `/admin` while signed in as `customer` | HTTP `403` error page |
| TC-09 | Admin CRUD & SNS Broadcast | Sign in as admin, add movie + city showtime, send SNS announcement | Persisted in DynamoDB; email delivered to confirmed SNS subscribers |

**Milestone 5 Verification Checklist & Evidence:**
- [ ] Screenshot of the home page filtered by City (`New York`) and Smart Picks.
- [ ] Screenshot of the 60-seat map with selected seats & live pricing summary.
- [ ] Screenshot of the Digital E-Ticket (`/bookings/<booking_id>`) showing **SNS Status (SENT)** and the actual **Amazon SNS confirmation email** in your inbox.
- [ ] Screenshot of the DynamoDB `MovieMagic_Bookings` item explorer showing the stored booking record.

---

### Milestone 6: Final Verification, Troubleshooting & Resource Cleanup

**Objective:** Troubleshoot any issues, confirm all evidence is saved, and safely delete project-owned AWS resources in dependency order to prevent ongoing charges.

#### Troubleshooting Guide
- **`AccessDeniedException` on DynamoDB/SNS:** Verify `MovieMagicEC2Role` is attached to `MovieMagic-Server` and `<AWS_ACCOUNT_ID>` / `<AWS_REGION>` are properly substituted in `MovieMagicAppPolicy`.
- **`ResourceNotFoundException`:** Confirm all 4 DynamoDB table names match exact case (`MovieMagic_Users`, `MovieMagic_Movies`, `MovieMagic_Showtimes`, `MovieMagic_Bookings`) in `us-east-1`.
- **SNS emails not arriving:** Check **SNS -> Subscriptions**; confirm status is **Confirmed** (not *Pending confirmation*) and check spam/junk folders.
- **Website unreachable on port 5000:** Verify `MovieMagic-SG` allows TCP `5000` from your current IP address and run `sudo systemctl status moviemagic` + `sudo journalctl -u moviemagic -n 50`.
- **403 CSRF Error:** Reload the form page before submitting so the session cookie matches the hidden `csrf_token`.

#### Safe Resource Cleanup Order (Only After Saving All Screenshots!)
1. **Amazon EC2:** Terminate `MovieMagic-Server` -> wait until state is **Terminated** -> delete security group `MovieMagic-SG`. (Delete key pair if no longer needed.)
2. **Amazon DynamoDB:** Delete `MovieMagic_Bookings`, `MovieMagic_Showtimes`, `MovieMagic_Movies`, and `MovieMagic_Users`.
3. **Amazon SNS:** Delete all subscriptions under `MovieMagicAlerts`, then delete topic `MovieMagicAlerts`.
4. **AWS IAM:** Open `MovieMagicEC2Role` -> detach `MovieMagicAppPolicy` -> delete role `MovieMagicEC2Role` -> delete policy `MovieMagicAppPolicy`.

**Milestone 6 Verification Checklist:**
- [ ] All screenshots saved locally before cleanup.
- [ ] EC2 instance terminated, 4 DynamoDB tables deleted, SNS topic deleted, IAM role/policy deleted, and AWS Billing Dashboard checked.

---

## 7. Official Documentation References

- **Amazon DynamoDB Conditional Writes & Optimistic Locking:** https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/WorkingWithItems.html#WorkingWithItems.ConditionalUpdate
- **Amazon SNS Email Notifications & Publish Limits:** https://docs.aws.amazon.com/sns/latest/dg/sns-email-notifications.html and https://docs.aws.amazon.com/sns/latest/api/API_Publish.html
- **IAM Roles for Amazon EC2 (Instance Profiles):** https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html
- **Flask Production Deployment with Gunicorn & ProxyFix:** https://flask.palletsprojects.com/en/stable/deploying/gunicorn/

---

## 8. Conclusion
By completing Movie Magic, you have architected, secured, and deployed a real cloud web application on Amazon EC2 using IAM Instance Profiles, DynamoDB optimistic locking for weekend/big-release seat contention, and Amazon SNS email fan-out notifications.
