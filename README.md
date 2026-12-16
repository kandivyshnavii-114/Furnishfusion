# FurnishFusion — Modern Furniture Marketplace

**FurnishFusion** is a responsive, full-stack furniture marketplace built with **Python Flask** and **AWS Boto3**, designed for deployment on **Amazon EC2** behind an **Elastic Load Balancer** with an **Auto Scaling Group**, **Amazon DynamoDB** for storage, **Amazon SNS** for automated checkout and status alerts, **AWS IAM** for least-privilege access control, and optional **Amazon S3**, **AWS Lambda**, and **Amazon SES** integrations.

## Project Structure

```text
FurnishFusion/
├── app.py                  # Complete Flask + Boto3 backend
├── requirements.txt        # Python dependencies
├── README.md               # Quickstart guide
├── DOCUMENTATION.md        # Complete AWS architecture, DynamoDB, IAM, SNS & EC2 guide
└── templates/              # All HTML templates with embedded CSS & JavaScript (no static/ folder)
    ├── _macros.html
    ├── base.html
    ├── index.html
    ├── product_detail.html
    ├── cart.html
    ├── checkout.html
    ├── orders.html
    ├── login.html
    ├── register.html
    └── admin.html
```

## Quickstart (Local Development)

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Run the Flask server:**
   ```bash
   python app.py
   ```
   By default (`STORAGE_MODE=auto`), `app.py` connects to Amazon DynamoDB and Amazon SNS when valid AWS credentials and tables are available, and seamlessly falls back to a local JSON database (`furnishfusion_local_db.json`) with pre-seeded furniture and demo accounts if AWS is not configured yet.

3. **Open in your browser:**
   - Storefront: `http://127.0.0.1:5000`
   - Health Check (ELB): `http://127.0.0.1:5000/health`

4. **Demo Accounts:**
   - **Admin (Collection Manager):** `admin@furnishfusion.com` / `Admin@123`
   - **Customer:** `alex@furnishfusion.com` / `Customer@123`

## Switching to Live AWS Mode

After creating the 4 DynamoDB tables and SNS topic (see [DOCUMENTATION.md](DOCUMENTATION.md)):

```bash
export AWS_REGION=us-east-1
export STORAGE_MODE=dynamodb
export SNS_TOPIC_ARN=arn:aws:sns:us-east-1:123456789012:FurnishFusion-OrderNotifications
python app.py --seed-aws
```

See [DOCUMENTATION.md](DOCUMENTATION.md) for the complete architecture, DynamoDB manual console creation steps, IAM policies, SNS setup, and EC2 Auto Scaling deployment guide.
