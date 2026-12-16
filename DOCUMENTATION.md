# FurnishFusion — Complete Project Documentation

## 1. Project Overview

**FurnishFusion** is a modern web-based furniture marketplace built with **Python Flask** and **AWS Boto3**. It provides an end-to-end e-commerce experience for browsing curated furniture collections, filtering by room/collection/price/availability, managing a persistent shopping cart, placing orders with automated **Amazon SNS** notifications, and administering collections and order fulfillment.

### Core Features
- **User Authentication:** Secure registration, sign-in, sign-out, password hashing (`Werkzeug`), role-based access (`customer` and `admin`), and automatic guest-to-account cart merging upon login.
- **Product Catalog Browsing:** Responsive storefront with curated furniture across 5 room categories (*Living Room, Bedroom, Dining, Workspace, Lighting & Decor*) and 4 collections (*Nordic Oak, Velvet Luxe, Atelier Brass, Minimalist Slate*).
- **Multi-Faceted Filtering & Search:** Filter by keyword, category, collection, minimum/maximum price, in-stock status, and sort order (featured, price low-to-high, price high-to-low, top rated, newest).
- **Persistent Cart Management:** Add items (including instant AJAX add-to-cart), increment/decrement quantities with live stock checks, remove items, clear cart, and automatic tax/free-shipping calculations.
- **Checkout & Automated Notifications:** Validates stock atomically in DynamoDB, decrements inventory, records the order, clears the cart, and publishes order confirmation alerts through **Amazon SNS** (with optional **AWS Lambda** and **Amazon SES** triggers).
- **Collection & Operations Portal (`/admin`):** Create, edit, and delete furniture pieces, update stock and featured flags, update customer order statuses (publishing SNS status alerts), and inspect live **AWS IAM / STS / EC2 / DynamoDB / SNS** diagnostics.

---

## 2. Cloud Architecture

```text
                        ┌───────────────────────────────┐
                        │        End Users (Web)        │
                        └───────────────┬───────────────┘
                                        │ HTTPS / HTTP
                        ┌───────────────▼───────────────┐
                        │  Elastic Load Balancer (ALB)  │
                        │     Health Check: /health     │
                        └───────────────┬───────────────┘
                                        │
                 ┌──────────────────────┴──────────────────────┐
                 │         EC2 Auto Scaling Group              │
                 │   ┌──────────────┐       ┌──────────────┐   │
                 │   │ EC2 Instance │       │ EC2 Instance │   │
                 │   │ Flask+Gunicorn│      │ Flask+Gunicorn│  │
                 │   │  (IAM Role)  │       │  (IAM Role)  │   │
                 │   └──────┬───────┘       └──────┬───────┘   │
                 └──────────┼──────────────────────┼───────────┘
                            │       Boto3 SDK      │
       ┌────────────────────┼──────────────────────┼────────────────────┐
       ▼                    ▼                      ▼                    ▼
┌─────────────┐      ┌─────────────┐       ┌──────────────┐     ┌──────────────┐
│  Amazon     │      │  Amazon     │       │  Amazon S3   │     │ AWS Lambda   │
│  DynamoDB   │      │  SNS Topic  │       │ (Asset URLs) │     │ & Amazon SES │
│ (4 Tables)  │      │ (Alerts)    │       │  (Optional)  │     │  (Optional)  │
└─────────────┘      └─────────────┘       └──────────────┘     └──────────────┘
```

### AWS Services Supported
1. **Amazon DynamoDB:** Serverless NoSQL database storing users, products, persistent shopping carts, and orders.
2. **Amazon SNS:** Publishes real-time order confirmation messages during checkout and shipment status updates from the admin dashboard.
3. **AWS IAM:** Secures service-to-service access via an EC2 Instance Profile Role (least-privilege permissions for DynamoDB, SNS, S3, Lambda, SES) and verifies active identity using `sts:GetCallerIdentity`.
4. **Amazon EC2 (with ELB & Auto Scaling):** Production-ready Flask application with `ProxyFix` for ALB headers, `/health` target-group health endpoint, EC2 IMDSv2 instance ID detection, and Gunicorn WSGI startup.
5. **Amazon S3 / AWS Lambda / Amazon SES (Optional Extension Hooks):** Supported in `app.py` via environment variables (`S3_BUCKET_NAME`, `LAMBDA_CONFIRM_FUNCTION`, `SES_SENDER_EMAIL`).

---

## 3. DynamoDB Database Design

FurnishFusion uses **4 dedicated Amazon DynamoDB tables** designed for fast, scan-free primary-key access for all user-facing operations.

### Table 1: `FurnishFusion_Users`
Stores registered customer and administrator accounts.
- **Partition Key (PK):** `email` (`String`) — guarantees unique user lookup (`GetItem`) on login without requiring a secondary index.
- **Attributes:**
  - `email` (String, PK)
  - `user_id` (String)
  - `full_name` (String)
  - `phone` (String)
  - `password_hash` (String)
  - `role` (String: `customer` or `admin`)
  - `created_at` (String, ISO-8601)

### Table 2: `FurnishFusion_Products`
Stores the furniture catalog, pricing, dimensions, materials, and live inventory counts.
- **Partition Key (PK):** `product_id` (`String`)
- **Attributes:**
  - `product_id` (String, PK)
  - `name` (String)
  - `category` (String)
  - `collection` (String)
  - `material` (String)
  - `dimensions` (String)
  - `color` (String)
  - `price` (Number / Decimal)
  - `stock` (Number)
  - `rating` (Number / Decimal)
  - `featured` (Boolean)
  - `image_url` (String — S3 key/URL or `svg:<preset>`)
  - `description` (String)
  - `created_at` (String)

### Table 3: `FurnishFusion_Cart`
Stores persistent shopping cart items per authenticated user.
- **Partition Key (PK):** `user_email` (`String`)
- **Sort Key (SK):** `product_id` (`String`)
- **Attributes:**
  - `user_email` (String, PK)
  - `product_id` (String, SK)
  - `product_name` (String)
  - `unit_price` (Number / Decimal)
  - `quantity` (Number)
  - `image_url` (String)
  - `updated_at` (String)

### Table 4: `FurnishFusion_Orders`
Stores completed furniture orders, shipping addresses, payment metadata, and SNS notification IDs.
- **Partition Key (PK):** `user_email` (`String`)
- **Sort Key (SK):** `order_id` (`String`)
- **Attributes:**
  - `user_email` (String, PK)
  - `order_id` (String, SK)
  - `customer_name` (String)
  - `items` (List of Maps)
  - `subtotal` (Number / Decimal)
  - `shipping_fee` (Number / Decimal)
  - `tax` (Number / Decimal)
  - `total_amount` (Number / Decimal)
  - `shipping_address` (Map)
  - `payment_method` (String)
  - `status` (String: `Confirmed`, `Processing`, `Shipped`, `Delivered`, `Cancelled`)
  - `sns_message_id` (String)
  - `sns_provider` (String)
  - `created_at` (String)

---

## 4. Manual Table Creation in AWS Console

Follow these steps in the **AWS Management Console** (select your target region, e.g., `us-east-1`):

1. Open **Amazon DynamoDB** &rarr; Click **Tables** &rarr; Click **Create table**.
2. Create each of the 4 tables with **On-demand** capacity mode (ideal for beginners and variable traffic):

| Table Name | Partition Key (Type) | Sort Key (Type) | Capacity Mode |
|---|---|---|---|
| `FurnishFusion_Users` | `email` (`String`) | *None* | On-demand |
| `FurnishFusion_Products` | `product_id` (`String`) | *None* | On-demand |
| `FurnishFusion_Cart` | `user_email` (`String`) | `product_id` (`String`) | On-demand |
| `FurnishFusion_Orders` | `user_email` (`String`) | `order_id` (`String`) | On-demand |

3. Wait until all 4 tables show status **Active**.
4. Seed the starter catalog and demo accounts from your machine or EC2 instance:
   ```bash
   python app.py --seed-aws
   ```

---

## 5. Amazon SNS Setup (Automated Checkout Notifications)

1. Open **Amazon SNS** in the AWS Console &rarr; Click **Topics** &rarr; **Create topic**.
2. Choose **Standard** type and name it `FurnishFusion-OrderNotifications`.
3. Click **Create subscription**:
   - **Protocol:** `Email` (or `SMS`)
   - **Endpoint:** Your email address (confirm the subscription via the confirmation email AWS sends you).
4. Copy the **Topic ARN**, e.g.:
   `arn:aws:sns:us-east-1:123456789012:FurnishFusion-OrderNotifications`
5. Set the environment variable before starting `app.py`:
   ```bash
   export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:123456789012:FurnishFusion-OrderNotifications"
   ```

---

## 6. AWS IAM Configuration (Least-Privilege Role)

Never hardcode AWS access keys inside `app.py`. When running on EC2, attach an **IAM Role** (Instance Profile) with the following custom policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FurnishFusionDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:BatchWriteItem",
        "dynamodb:Query",
        "dynamodb:Scan",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:*:*:table/FurnishFusion_Users",
        "arn:aws:dynamodb:*:*:table/FurnishFusion_Products",
        "arn:aws:dynamodb:*:*:table/FurnishFusion_Cart",
        "arn:aws:dynamodb:*:*:table/FurnishFusion_Orders"
      ]
    },
    {
      "Sid": "FurnishFusionSNSPublish",
      "Effect": "Allow",
      "Action": [
        "sns:Publish"
      ],
      "Resource": "arn:aws:sns:*:*:FurnishFusion-OrderNotifications"
    },
    {
      "Sid": "FurnishFusionSTSCheck",
      "Effect": "Allow",
      "Action": [
        "sts:GetCallerIdentity"
      ],
      "Resource": "*"
    }
  ]
}
```

### Creating the EC2 IAM Role
1. Open **AWS IAM** &rarr; **Roles** &rarr; **Create role**.
2. Trusted entity type: **AWS service** &rarr; Use case: **EC2**.
3. Attach the inline or customer-managed policy above (plus `AmazonS3ReadOnlyAccess` / `AmazonSESFullAccess` if using optional S3/SES hooks).
4. Name the role `FurnishFusion-EC2-Role`.

---

## 7. Amazon EC2, ELB & Auto Scaling Deployment Guide

### Step A: Launch Template & User Data
1. Open **EC2** &rarr; **Launch Templates** &rarr; **Create launch template**.
2. Choose **Amazon Linux 2023** (or Ubuntu 22.04 LTS), instance type `t3.micro` or `t3.small`.
3. Under **Advanced details &rarr; IAM instance profile**, select `FurnishFusion-EC2-Role`.
4. Security Group inbound rules: allow **HTTP (80)** / **Port 5000** from the Load Balancer Security Group (and SSH 22 from your IP).
5. Paste the following **User Data** script (adjust repo URL and `SNS_TOPIC_ARN`):

```bash
#!/bin/bash
yum update -y
yum install -y python3 python3-pip git

mkdir -p /opt/furnishfusion
cd /opt/furnishfusion
# Copy or clone your FurnishFusion files into /opt/furnishfusion
pip3 install -r requirements.txt

export AWS_REGION="us-east-1"
export STORAGE_MODE="dynamodb"
export FLASK_SECRET_KEY="replace-with-strong-random-secret"
export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:123456789012:FurnishFusion-OrderNotifications"

# Seed initial catalog safely (no-op if already seeded)
python3 app.py --seed-aws || true

# Start production WSGI server on port 5000
nohup gunicorn --workers 3 --bind 0.0.0.0:5000 app:app > /var/log/furnishfusion.log 2>&1 &
```

### Step B: Target Group & Application Load Balancer (ELB)
1. **EC2 &rarr; Target Groups &rarr; Create target group**:
   - Target type: **Instances**
   - Protocol / Port: **HTTP : 5000**
   - Health check path: **`/health`** (returns HTTP 200 JSON with instance ID and DynamoDB mode)
2. **EC2 &rarr; Load Balancers &rarr; Create Application Load Balancer**:
   - Internet-facing, listening on HTTP : 80 (and HTTPS : 443 with ACM certificate in production).
   - Forward traffic to the FurnishFusion target group.

### Step C: Auto Scaling Group (ASG)
1. **EC2 &rarr; Auto Scaling Groups &rarr; Create Auto Scaling group**:
   - Select your **FurnishFusion Launch Template**.
   - Select at least **2 Availability Zones** for high availability.
   - Attach to the **FurnishFusion Target Group** and enable **ELB health checks**.
   - Set capacity: Desired `2`, Min `2`, Max `4` with a Target Tracking policy (e.g., Average CPU Utilization = `60%`).

---

## 8. Environment Variables Reference

| Variable | Default | Description |
|---|---|---|
| `FLASK_SECRET_KEY` | dev fallback | Strong random secret key for Flask session cookies |
| `AWS_REGION` | `us-east-1` | AWS region hosting DynamoDB and SNS |
| `STORAGE_MODE` | `auto` | `auto` (use DynamoDB if reachable, else local JSON), `dynamodb` (strict AWS), or `local` |
| `DYNAMODB_USERS_TABLE` | `FurnishFusion_Users` | DynamoDB Users table name |
| `DYNAMODB_PRODUCTS_TABLE` | `FurnishFusion_Products` | DynamoDB Products table name |
| `DYNAMODB_CART_TABLE` | `FurnishFusion_Cart` | DynamoDB Cart table name |
| `DYNAMODB_ORDERS_TABLE` | `FurnishFusion_Orders` | DynamoDB Orders table name |
| `SNS_TOPIC_ARN` | *(empty)* | Amazon SNS Topic ARN for order confirmations & updates |
| `S3_BUCKET_NAME` | *(empty)* | Optional Amazon S3 bucket name for furniture photos |
| `LAMBDA_CONFIRM_FUNCTION` | *(empty)* | Optional AWS Lambda function name invoked asynchronously on order placement |
| `SES_SENDER_EMAIL` | *(empty)* | Optional verified Amazon SES sender email for HTML/text receipts |
