# ================================================
# Fraud / Anomaly Monitoring ETL Pipeline 
# Nme : Komal Kaur
# Description: End-to-end ETL + Risk Scoring Pipeline
# ===================================================

import os
import pandas as pd
import numpy as np
import json
import logging
import time

# ==================
# CONFIGURATION
# ==================

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_PATH = os.path.join(BASE_DIR, "raw_data")
OUTPUT_PATH = os.path.join(BASE_DIR, "data")

os.makedirs(OUTPUT_PATH, exist_ok=True)

# =========================
# LOGGING CONFIGURATION
# =========================

LOG_FILE = os.path.join(BASE_DIR, "etl_pipeline.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("etl_pipeline")
logger.setLevel(logging.INFO)

# =================================
#  EXTRACT (CSV + JSON)
# =================================

def extract():
    logger.info("STEP 1: Loading datasets")

    dataset = {}

    # CSV FILES
    files = {
        "users": "users.csv",
        "sessions": "sessions.csv",
        "orders": "orders.csv",
        "order_items": "order_items.csv",
        "payments": "payments.csv",
        "shipments": "shipments.csv",
        "refunds": "refunds.csv",
        "coupons":"coupons.csv"
    }

    for key, file in files.items():
        path = os.path.join(RAW_PATH, file)
        try:
            dataset[key] = pd.read_csv(path)
            logger.info(f"{file} loaded successfully")
        except Exception as e:                                         
            logger.exception(f"Error loading {file}")

# PRODUCTS JSON
    try:
        products_path = os.path.join(RAW_PATH, "products.json")
        dataset["products"] = pd.read_json(products_path)
        logger.info("products.json loaded successfully")
    except Exception:
        logger.exception("Error loading products.json")

# META JSON (Schema file )
    try:
        meta_path = os.path.join(RAW_PATH, "meta.json")
        with open(meta_path, "r") as f:
            dataset["meta"] = json.load(f)

        logger.info("meta.json loaded successfully")
        logger.info(f"Meta keys: {list(dataset['meta'].keys())}")
    
    except Exception:
        logger.exception("Error loading meta.json")
    logger.info(f"Tables extracted: {list(dataset.keys())}")

    return dataset

# ========================
#  CLEANING
# ========================

def standardize_text(df):
    """
    Standardizes text columns safely:
    - trims spaces
    - converts to lowercase
    - does NOT modify primary keys or numeric columns
    """

    df = df.copy()

    # Columns (unmodified)
    protected_columns = {
        "user_id",
        "order_id",
        "session_id",
        "payment_id",
        "shipment_id",
        "refund_id"
    }

    for col in df.select_dtypes(include="object").columns:

        if col not in protected_columns:

            df[col] = (
                df[col]
                .str.strip()
                .str.lower()
            )
        df[col] = df[col].replace(["nan","none","null",""], np.nan)
    return df

# =================================
# SCHEMA VALIDATION LAYER
# =================================

def validate_schema(dataset):

    logger.info("STEP 2: Validating dataset schema")

    required_schema = {

        "users": [
            "user_id","signup_date","home_pincode"
        ],

        "coupons":[
            "coupon_id","min_cart_value","max_discount"
        ],

        "sessions": [
            "session_id","user_id","session_ts","device_id"
        ],

        "orders": [
            "order_id","user_id","session_id","order_ts",
            "gross_amount","discount_amount","net_amount",
            "payment_method","shipping_pincode","coupon_id"
            
        ],

        "order_items":[
            "order_id","product_id","quantity","unit_price"
        ],

        "payments":[
            "payment_id","order_id","payment_status","payment_ts"
        ],

        "shipments":[
            "shipment_id","order_id","shipment_status"
        ],

        "refunds":[
            "refund_id","order_id","refund_amount"
        ]
    }

    for table, cols in required_schema.items():

        if table not in dataset:
            raise ValueError(f"Missing table: {table}")

        df = dataset[table]

        missing_cols = [
            col for col in cols if col not in df.columns
        ]

        if missing_cols:
            raise ValueError(
                f"{table} missing columns: {missing_cols}"
            )

    logger.info("Schema validation passed successfully")

# =================================
# DATA QUALITY AUDIT LAYER
# =================================

def audit_dataset(dataset):

    logger.info("STEP 3: Running Data Quality Audit")

    for name, df in dataset.items():

        if not isinstance(df, pd.DataFrame):
            continue

        logger.info("="*60)
        logger.info(f"DATA AUDIT REPORT: {name}")
        logger.info("="*60)

        logger.info(f"Shape: {df.shape}")
        logger.info(f"Columns: {list(df.columns)}")
        logger.info("Missing Values:")
        logger.info(df.isnull().sum())

        logger.info("Unique Values:")
        logger.info(df.nunique())

        # numeric summry
        numeric_cols = df.select_dtypes(include=["number"])

        if len(numeric_cols.columns) > 0:
            logger.info("Numeric Summary:")
            logger.info(numeric_cols.describe())

        duplicate_rows = df.duplicated().sum()
        logger.info(f"Exact Duplicates: {duplicate_rows}")

    logger.info("Data Quality Audit Completed")


def clean_data(dataset):

  
    logger.info("STEP 4: Cleaning Layer Started")

    # casing
    for key in dataset:
        if isinstance(dataset[key], pd.DataFrame):
            dataset[key] = standardize_text(dataset[key])

    # Validate Required Tables
    required_tables = [
        "users","sessions","orders","order_items",
        "payments","shipments","refunds","coupons","products"
    ]

    for table in required_tables:
        if table not in dataset:
            raise ValueError(f"Missing required table: {table}")
    logger.info(f"Tables loaded for cleaning: {list(dataset.keys())}")



# ===========================
# MISSING VALUE HANDLING 
# ===========================

    logger.info("STEP 5:Handling missing values")

# ===============================
# USERS
# ===============================

    users = dataset["users"]

    # Drop rows with missing primary key
    users = users[users["user_id"].notna()]

    # Pincode missing → flag (fraud signal)
    users["home_pincode"] = users["home_pincode"].fillna("unknown")

    dataset["users"] = users
    logger.info(f"Users after missing handling: {len(users)}")

# ================================
# SESSIONS
# ================================

    sessions = dataset["sessions"]

    sessions = sessions[sessions["session_id"].notna()]


    sessions["device_id"] = sessions["device_id"].fillna("unknown_device")

    dataset["sessions"] = sessions

# ================================
# ORDERS
# ================================

    orders = dataset["orders"]

    orders = orders[orders["order_id"].notna()]

    # Monetary fields → fill 0
    money_cols = ["gross_amount", "discount_amount", "net_amount"]

    for col in money_cols:
        if col in orders.columns:
            orders[col] = orders[col].fillna(0)

    orders = orders[orders["order_ts"].notna()]

    dataset["orders"] = orders

# ================================
# ORDER ITEMS
# ================================

    items = dataset["order_items"]

    items = items[items["order_id"].notna()]

    items["quantity"] = items["quantity"].fillna(0)
    items["unit_price"] = items["unit_price"].fillna(0)

    dataset["order_items"] = items

# ================================
# PAYMENTS
# ================================

    payments = dataset["payments"]

    payments = payments[payments["order_id"].notna()]

    payments["payment_status"] = payments["payment_status"].fillna("unknown")


    dataset["payments"] = payments

# ================================
# SHIPMENTS
# ================================

    shipments = dataset["shipments"]

    shipments = shipments[shipments["order_id"].notna()]

    shipments["shipment_status"] = shipments["shipment_status"].fillna("unknown")
    

    dataset["shipments"] = shipments

# ================================
# REFUNDS
# ================================

    refunds = dataset["refunds"]

    refunds = refunds[refunds["order_id"].notna()]

    refunds["refund_amount"] = refunds["refund_amount"].fillna(0)


    dataset["refunds"] = refunds

# ================================
# COUPONS
# ================================

    coupons = dataset["coupons"]

    coupons["min_cart_value"] = coupons["min_cart_value"].fillna(0)
    coupons["max_discount"] = coupons["max_discount"].fillna(0)

    dataset["coupons"] = coupons

    logger.info("Missing value handling completed")

# ===============================
# NUMERIC CASTING
# ==============================
    numeric_schema = {
        "orders": ["gross_amount", "discount_amount", "net_amount"],
        "order_items": ["quantity", "unit_price"],
        "refunds": ["refund_amount"]   
    }

    for table, cols in numeric_schema.items():
        for col in cols:
            if col in dataset[table].columns:
                dataset[table][col] = pd.to_numeric(
                    dataset[table][col],
                    errors="coerce"
                )

# =================================
# DUPLICATE HANDLING 
# ============================

    logger.info("STEP 6:Removing duplicates with business logic")

    # USERS → keep latest signup if duplictes

    if "signup_ts" in dataset["users"].columns:
        dataset["users"]["signup_ts"] = pd.to_datetime(
            dataset["users"]["signup_ts"], errors="coerce"
        )
        dataset["users"] = (
            dataset["users"]
            .sort_values("signup_ts", ascending=False)
            .drop_duplicates(subset="user_id", keep="first")
        )
    else:
        dataset["users"] = dataset["users"].drop_duplicates(subset="user_id")

    logger.info(f"Users after dedupe: {len(dataset['users'])}")

    # SESSIONS → keep latst session timestmp

    dataset["sessions"]["session_ts"] = pd.to_datetime(
        dataset["sessions"]["session_ts"], errors="coerce"
    )

    dataset["sessions"] = (
        dataset["sessions"]
        .sort_values("session_ts", ascending=False)
        .drop_duplicates(subset="session_id", keep="first")
    )

    logger.info(f"Sessions after dedupe: {len(dataset['sessions'])}")

    # ORDERS → keep latest order timestamp

    dataset["orders"]["order_ts"] = pd.to_datetime(
        dataset["orders"]["order_ts"], errors="coerce"
    )

    dataset["orders"] = (
        dataset["orders"]
        .sort_values("order_ts", ascending=False)
        .drop_duplicates(subset="order_id", keep="first")
    )

    logger.info(f"Orders after dedupe: {len(dataset['orders'])}")

    # ORDER ITEMS → exact duplicate rows only

    dataset["order_items"] = dataset["order_items"].drop_duplicates()
    logger.info(f"Order Items after dedupe: {len(dataset['order_items'])}")

    # PAYMENTS → keep latst pymnt pr payment_id

    if "payment_id" in dataset["payments"].columns:
        dataset["payments"]["payment_ts"] = pd.to_datetime(
            dataset["payments"]["payment_ts"], errors="coerce"
        )
        dataset["payments"] = (
            dataset["payments"]
            .sort_values("payment_ts", ascending=False)
            .drop_duplicates(subset="payment_id", keep="first")
        )
    else:
        dataset["payments"] = dataset["payments"].drop_duplicates()

    logger.info(f"Payments after dedupe: {len(dataset['payments'])}")

    # SHIPMENTS

    dataset["shipments"] = dataset["shipments"].drop_duplicates()
    logger.info(f"Shipments after dedupe: {len(dataset['shipments'])}")

    # REFUNDS

    dataset["refunds"] = dataset["refunds"].drop_duplicates()
    logger.info(f"Refunds after dedupe: {len(dataset['refunds'])}")

    # COUPONS

    dataset["coupons"] = dataset["coupons"].drop_duplicates()
    logger.info(f"Coupons after dedupe: {len(dataset['coupons'])}")

    # PRODUCTS
    
    dataset["products"] = dataset["products"].drop_duplicates()
    logger.info(f"Products after dedupe: {len(dataset['products'])}")


# =================================
# PRIMARY KEY VALIDATION
# =================================

    logger.info("STEP 7:Validating primary key uniqueness")

    assert dataset["users"]["user_id"].is_unique, \
        "Duplicate user_id detected"

    assert dataset["sessions"]["session_id"].is_unique, \
        "Duplicate session_id detected"

    assert dataset["orders"]["order_id"].is_unique, \
        "Duplicate order_id detected"

    logger.info("Primary key validation passed")
   

# =======================================
# REMOVE IMPOSSIBLE NEGATIVE VALUES
# =======================================
    orders = dataset["orders"]

    orders = orders[
        (orders["gross_amount"] >= 0) &
        (orders["discount_amount"] >= 0) &
        (orders["net_amount"] >= 0)
    ]
    
    dataset["orders"] = orders

# ============================================================
# FOREIGN KEY INTEGRITY 
# ============================================================

    logger.info("STEP 8:Validating and enforcing foreign key integrity")

# ================================
# ORDERS → USERS
# ================================

    valid_user_ids = set(dataset["users"]["user_id"])
    invalid_orders_users = dataset["orders"][~dataset["orders"]["user_id"].isin(valid_user_ids)]

    logger.info(f"Invalid orders (user_id mismatch): {len(invalid_orders_users)}")

    dataset["orders"] = dataset["orders"][
        dataset["orders"]["user_id"].isin(valid_user_ids)
    ]

# ================================
# ORDERS → SESSIONS
# ================================

    valid_session_ids = set(dataset["sessions"]["session_id"])

    invalid_orders_sessions = dataset["orders"][~dataset["orders"]["session_id"].isin(valid_session_ids)]

    logger.info(f"Invalid orders (session_id mismatch): {len(invalid_orders_sessions)}")

    dataset["orders"] = dataset["orders"][
        dataset["orders"]["session_id"].isin(valid_session_ids)
    ]

# ================================
# ORDER_ITEMS → ORDERS
# ================================

    valid_order_ids = set(dataset["orders"]["order_id"])

    invalid_items = dataset["order_items"][~dataset["order_items"]["order_id"].isin(valid_order_ids)]

    logger.info(f"Invalid order_items (order_id mismatch): {len(invalid_items)}")

    dataset["order_items"] = dataset["order_items"][
        dataset["order_items"]["order_id"].isin(valid_order_ids)
    ]

# ================================
# PAYMENTS → ORDERS
# ================================

    invalid_payments = dataset["payments"][~dataset["payments"]["order_id"].isin(valid_order_ids)]

    logger.info(f"Invalid payments (order_id mismatch): {len(invalid_payments)}")

    dataset["payments"] = dataset["payments"][
        dataset["payments"]["order_id"].isin(valid_order_ids)
    ]

# ================================
# SHIPMENTS → ORDERS
# ================================

    invalid_shipments = dataset["shipments"][~dataset["shipments"]["order_id"].isin(valid_order_ids)]

    logger.info(f"Invalid shipments (order_id mismatch): {len(invalid_shipments)}")

    dataset["shipments"] = dataset["shipments"][
        dataset["shipments"]["order_id"].isin(valid_order_ids)
    ]

# ================================
# REFUNDS → ORDERS
# ================================

    invalid_refunds = dataset["refunds"][~dataset["refunds"]["order_id"].isin(valid_order_ids)]

    logger.info(f"Invalid refunds (order_id mismatch): {len(invalid_refunds)}")

    dataset["refunds"] = dataset["refunds"][
        dataset["refunds"]["order_id"].isin(valid_order_ids)
    ]

    logger.info("Foreign key integrity enforced successfully")

    dataset["orders"] = dataset["orders"].reset_index(drop=True)
    orders = dataset["orders"]

    return dataset

# ========================
# FEATURE ENGINEERING 
# ========================

def feature_engineering(dataset):

    # ==================================================
    # FRAUD / RISK SIGNAL ENGINEERING LAYER
    # All anomaly flags below are treated as independent fraud signals
    # Each signal contributes to composite risk score
    # ====================================================
     
    logger.info("STEP 9: Starting Feature Engineering Layer")

    orders = dataset["orders"].copy()
    users = dataset["users"].copy()
    sessions = dataset["sessions"].copy()
    payments = dataset["payments"].copy()
    order_items = dataset["order_items"].copy()
    refunds = dataset["refunds"].copy()
    shipments = dataset["shipments"].copy()
    products = dataset["products"].copy()

# ==============================================
# FRAUD SIGNAL : Late Night Order
# Orders placed between 12AM-5AM are higher risk
# ==============================================

    orders["order_ts"] = pd.to_datetime(orders["order_ts"], errors="coerce")
    orders["late_night_order_flag"] = (
        orders["order_ts"].dt.hour.between(0,5)
    ).astype(int)

# ==============================================
# FRAUD SIGNAL : High  Discount Anomaly
# Unusually high discount >40% may indicate coupon abuse
# ==============================================

    orders["coupon_discount_pct"] = np.where(
        orders["gross_amount"] > 0,
        orders["discount_amount"] / orders["gross_amount"],
        0
    )

    orders["high_discount_flag"] = (
        orders["coupon_discount_pct"] >= 0.4
        ).astype(int)
    

# ==============================================
# FRAUD SIGNAL : Cash On Delivery (COD)
# COD Orders generally carry higher operational risk
# ==============================================
    orders["payment_method"] = orders["payment_method"].fillna("unknown")

    orders["cod_flag"] = (
        orders["payment_method"].str.lower().eq("cod")
    ).astype(int)

# =============================================
# FRAUD SIGNAL : High Device Reuse
# Same device used by many users → possible mule network
# =============================================

    sessions["device_id"] = sessions["device_id"].fillna("unknown_device")

    device_reuse = (
        sessions.groupby("device_id")
        .agg(device_reuse_count=("user_id","nunique"))
        .reset_index()
    )

    sessions = sessions.merge(device_reuse, on="device_id", how="left")

    orders = orders.merge(
        sessions[["session_id","device_id","device_reuse_count"]],
        on="session_id",
        how="left"
    )

    orders["device_reuse_count"] = orders["device_reuse_count"].fillna(0)

    device_threshold = orders["device_reuse_count"].quantile(0.99)

    orders["device_reuse_flag"] = (
        orders["device_reuse_count"] > device_threshold # anomaly thrshold
    ).astype(int)

# =========================================
# Fraud Signal : Shared IP anomly
# Multiple users using sme IP may indicte coordinated activitty
# =========================================

    if "ip_hash" in sessions.columns:

        ip_reuse = (
            sessions.groupby("ip_hash")
            .agg(ip_user_count=("user_id","nunique"))
            .reset_index()
        )

        sessions = sessions.merge(ip_reuse, on="ip_hash", how="left")

        orders = orders.merge(
            sessions[["session_id","ip_user_count"]],
            on="session_id",
            how="left"
        )

        orders["ip_user_count"] = orders["ip_user_count"].fillna(0)

        ip_threshold = orders["ip_user_count"].quantile(0.95)

        orders["shared_ip_flag"] = (
            orders["ip_user_count"] > ip_threshold
        ).astype(int)
    else:
        orders["shared_ip_flag"] = False

# ==================================================
# FRAUD SIGNAL : High Session Burst
# >10 sessions per user per day → bot / scriptd activity
# ==================================================

    sessions["session_ts"] = pd.to_datetime(sessions["session_ts"], errors="coerce")
    sessions["session_date"] = sessions["session_ts"].dt.date

    sessions_burst = (
        sessions.groupby(["user_id","session_date"])
        .size()
        .reset_index(name="daily_session_count")
    )

    burst_threshold = sessions_burst["daily_session_count"].quantile(0.99)

    burst_users = sessions_burst[
        sessions_burst["daily_session_count"] > burst_threshold
    ][["user_id"]]

    orders = orders.merge(
        burst_users.assign(high_session_burst_flag=True),
        on="user_id",
        how="left"
    )

    orders["high_session_burst_flag"] = orders["high_session_burst_flag"].fillna(False).astype(bool)

# ========================================
# FRAUD SIGNAL : High Shipping Reuse
# Same shipping pincode used by mny users
# ========================================
    
    # Ensure consistent datatype
    orders["shipping_pincode"] = orders["shipping_pincode"].astype(str)

    pincode_reuse = (
        orders.groupby("shipping_pincode")
        .agg(pincode_reuse_count=("user_id","nunique"))
        .reset_index()
    )

    orders = orders.merge(pincode_reuse,on="shipping_pincode",how="left")

    pincode_threshold = orders["pincode_reuse_count"].quantile(0.95) # anomaly threshold

    orders["pincode_reuse_flag"] = (
        orders["pincode_reuse_count"] > pincode_threshold   
    ).astype(int)


# =====================
# SHIPPING CITY TIER
# =====================

    metro_pincodes = dataset.get("meta", {}).get("config", {}).get("metro_pincodes", ["110001","400001","560001"]) # Example metro pincodes

    orders["shipping_city_tier"] = np.where(
        orders["shipping_pincode"].isin(metro_pincodes),
        "Tier 1",
        "Tier 2/3"
    )


# ======================
# ORDER ITEM FEATURES
# ======================

    item_agg = (
        order_items.groupby("order_id")
        .agg(
            total_qty=("quantity", "sum"),
            item_count=("product_id", "nunique"),
        )
        .reset_index()
    )

    orders = orders.merge(item_agg, on="order_id", how="left")


    orders["total_qty"] = orders["total_qty"].fillna(0)
    orders["item_count"] = orders["item_count"].fillna(0)

# =============================================
# FRAUD SIGNAL : Quantity Outlier (IQR Based)
# Abnormaly high quantity orders
# =============================================

    q1 = orders["total_qty"].quantile(0.25)
    q3 = orders["total_qty"].quantile(0.75)
    iqr = q3 - q1
    qty_threshold = q3 + 1.5 * iqr
    

    orders["qty_outlier_flag"] =(
        orders["total_qty"] > qty_threshold
    ).astype(int)

# ========================================================
# FRAUD SIGNAL : Multiple Payment Failures Before Success
# Repeatd pymnt failures may indicate card tsting
# ========================================================

    payments = payments.sort_values(["order_id","payment_ts"])

    payments["payment_status"] = payments["payment_status"].str.lower()

    payments["is_success"] = payments["payment_status"] == "success"
    payments["is_fail"] = payments["payment_status"].isin(["fail","failed"])

   

    def count_fail_before_success(group):

        fail_count = 0

        for _, row in group.iterrows():

            if row["is_success"]:
                break

            if row["is_fail"]:
                fail_count += 1

        return fail_count


    if len(payments) > 0:

        payment_failures = (
            payments.groupby("order_id", group_keys=False)
            .apply(count_fail_before_success)
            .reset_index(name="payment_fail_count_before_success")
        )

    else:

        payment_failures = pd.DataFrame(
            columns=["order_id", "payment_fail_count_before_success"]
        )


    orders = orders.merge(
        payment_failures,
        on="order_id",
        how="left"
    )

    orders["payment_fail_count_before_success"] = orders["payment_fail_count_before_success"].fillna(0)

    orders["payment_fail_flag"] = (
        orders["payment_fail_count_before_success"] >= 2
    ).astype(int)

#==========================
# TOP CATEGORY PER ORDER
# =========================

    # MRGE order_items with products for category

    order_items = order_items.merge(
        products[["product_id", "category"]],
        on="product_id",
        how="left"
    )
    
    # TOP category ( most frequent category per order)
    top_category = (
        order_items.groupby(["order_id","category"])
        .size()
        .reset_index(name="category_count")
    )
    
    top_category = (
        top_category.sort_values(["order_id", "category_count"], ascending=[True, False])
        .drop_duplicates(subset="order_id")
        [["order_id","category"]]
        .rename(columns={"category": "top_category"})
    )

    orders = orders.merge(top_category, on="order_id", how="left")
    

# ======================
#  CATEGORY Z-SCORE  
# ======================

    cat_stats = (
        orders.groupby("top_category")
        .agg(
            mean_cat_value=("net_amount","mean"),
            std_cat_value=("net_amount","std")
        )
        .reset_index()
    )

    orders = orders.merge(cat_stats,on="top_category",how="left")
   

    orders["std_cat_value"] = orders["std_cat_value"].replace(0, np.nan)

    orders["order_value_zscore_numeric"] = (
        (orders["net_amount"] - orders["mean_cat_value"])
        / orders["std_cat_value"]
    )

    orders["order_value_zscore_numeric"] = orders["order_value_zscore_numeric"].fillna(0)

    orders["order_value_zscore_by_category"] = (
        orders["order_value_zscore_numeric"].abs() > 3
    )
# =============================================
# FRAUD SIGNAL : New User (<=7)
# Frsh accounts are statisticaly higher risk
# =============================================

    users["signup_date"] = pd.to_datetime(users["signup_date"], errors="coerce")

    orders = orders.merge(
        users[["user_id","signup_date","home_pincode"]],
        on="user_id",
        how="left"
    )
   

    orders["new_user_flag"] = np.where(
        orders["signup_date"].notna(),
        (orders["order_ts"] - orders["signup_date"]).dt.days <= 7,
        False
    )



# ====================================================
# FRAUD SIGNAL : RTO (Return To Origin)
# Shipment returned → operational fraud indictor
# ====================================================

    shipments["rto_flag"] = shipments["shipment_status"] == "rto"

    rto_agg = (
        shipments.groupby("order_id")
        .agg(rto_flag=("rto_flag","max"))
        .reset_index()
    )

    orders = orders.merge(rto_agg, on="order_id", how="left")
    
    orders["rto_flag"] = orders["rto_flag"].fillna(False).astype(bool)

# ======================================
#   FRAUD SIGNAL : USER HISTORICAL RTO RATE 
# ======================================

    user_rto_rate = (
        shipments.groupby("order_id")
        .agg(rto_flag=("rto_flag","max"))
        .reset_index()
    )

    user_rto_rate = user_rto_rate.merge(
        orders[["order_id","user_id"]],
        on="order_id",
        how="left"
    )

    user_rto_rate = (
        user_rto_rate.groupby("user_id")
        .agg(user_rto_rate=("rto_flag","mean"))
        .reset_index()
    )

    orders = orders.merge(user_rto_rate, on="user_id", how="left")

    orders["user_rto_rate"] = orders["user_rto_rate"].fillna(0)

    orders["high_user_rto_flag"] = (
        orders["user_rto_rate"] > 0.3
    ) 


# ====================================================
# FRAUD SIGNAL : Home VS Shipping Pincode Mismatch
# Different shipping location than registered address
# ====================================================

    orders["pincode_mismatch_flag"] = (
        orders["shipping_pincode"].astype(str) !=
        orders["home_pincode"].astype(str)
    )

    
# ===================================================
# FRAUD SIGNAL : High Refund Ratio
# Refund amount >80% of order value
# ===================================================


    refund_agg = (
        refunds.groupby("order_id")
        .agg(
            total_refund_amount=("refund_amount", "sum")
        )
        .reset_index()
    )

    orders = orders.merge(refund_agg, on="order_id", how="left")
    

    orders["total_refund_amount"] = orders["total_refund_amount"].fillna(0)

    orders["refund_ratio"] = np.where(
        orders["net_amount"] > 0,
        orders["total_refund_amount"] / orders["net_amount"],
        0
    )

    orders["high_refund_ratio"] = orders["refund_ratio"] > 0.8
 
# =====================================
#  USER-LEVEL BEHAVIOR AGGREGATION
# =====================================

    user_agg = (
        orders.groupby("user_id")
        .agg(
            user_total_orders=("order_id","count"),
            user_total_spend=("net_amount","sum"),
            user_avg_order_value=("net_amount","mean"),
            user_high_refund_orders=("high_refund_ratio","sum"),
            user_rto_orders=("rto_flag","sum"),
        )
        .reset_index()
    )

    user_agg["user_refund_ratio"] = (
        user_agg["user_high_refund_orders"] /
        user_agg["user_total_orders"]
    )

    orders = orders.merge(user_agg, on="user_id", how="left")

    orders["high_user_refund_flag"] = (
        orders["user_refund_ratio"] > 0.3
    )

# ==============================
# LOSS PROXY MODELING
# ==============================
    orders["rto_loss_proxy"] = (
        orders["net_amount"] *
        orders["cod_flag"] *
        orders["rto_flag"]
    )

    orders["total_loss_exposure"] = (
        orders["total_refund_amount"] +
        orders["rto_loss_proxy"]
    )


# =========================================
# FRAUD SIGNAL: Multi Coupon Misuse
# Same coupon used excessively by sme user
# ==========================================

    coupon_usage = (
        orders[orders["coupon_id"].notna()]
        .groupby(["user_id","coupon_id"])
        .size()
        .reset_index(name="coupon_use_count")
    )

    coupon_abuse = coupon_usage[
        coupon_usage["coupon_use_count"] >= 3
    ]

    orders["multi_coupon_user_flag"] = orders["user_id"].isin(
        coupon_abuse["user_id"]
    ).astype(int)

# ======================================================
# COMPOSITE FRAUD RISK SCORING MODEL
# ======================================================
        # Risk score calculated using weighted sum of fraud signals
        # Higher weight gven to severe fraud indicators
        # Refund & pyment abuse signls weighted higher thn behavioral anomalies
    
    weights = {
        # Late Night Order
        "late_night_order_flag": 5,

        # High Discount Anomaly
        "high_discount_flag": 8,

        # COD
        "cod_flag": 5,

        # High Device Reuse Anomaly
        "device_reuse_flag": 10,

        # NETWORK SIGNAL
        "shared_ip_flag": 10,

        # High Session Burst (bot)
        "high_session_burst_flag": 8,

        # High Shipping Pincode Reuse Anomaly
        "pincode_reuse_flag": 10,

        # Quantity Anomaly (IQR Based)
        "qty_outlier_flag": 6,

        #  Multiple Payment Failures Before Success
        "payment_fail_flag": 15,

        # Z SCORE
        "order_value_zscore_by_category": 15,

        # New User (<=7 days)
        "new_user_flag": 6,

        # RTO
        "rto_flag": 6,

        # HIGH USER FLAG
        "high_user_rto_flag": 10,

        # Home vs Shipping Pincode Mismatch
        "pincode_mismatch_flag": 10,

        # High Refund Ratio
        "high_refund_ratio": 15,

        # USER-LEVEL
        "high_user_refund_flag": 10,

        # Multi Coupon Misuse
        "multi_coupon_user_flag": 8,

    }

    missing_signals = [
        col for col in weights
        if col not in orders.columns
    ]

    assert len(missing_signals) == 0, f"Missing fraud signals: {missing_signals}"

# ---------------------------------
# RAW WEIGHTED SCORE
# ---------------------------------

    orders[list(weights.keys())] = orders[list(weights.keys())].fillna(0)

    # =====================================
# NORMALIZED RISK SCORE (0–100)
# =====================================

    total_weight = sum(weights.values())

    normalized_weights = {
        k: (v / total_weight) * 100
        for k, v in weights.items()
    }

    orders["risk_score"] = orders[list(normalized_weights.keys())].dot(
        pd.Series(normalized_weights)
    )

# ---------------------------------------------------------
# FRAUD INTENSITY FEATURE
# Counts how many fraud signals triggered per order
# Useful for risk explanation and monitoring
# ---------------------------------------------------------

    signal_cols = list(weights.keys())

    orders["fraud_signal_count"] = (
        orders[signal_cols]
        .fillna(0)
        .astype(int)
        .sum(axis=1)
    )

    orders["fraud_signal_density"] = (
        orders["fraud_signal_count"] / len(weights)
    )



# =======================
# RISK BUCKET
# =======================
   
    high_threshold = orders["risk_score"].quantile(0.90)
    medium_threshold = orders["risk_score"].quantile(0.70)

    orders["risk_band"] = "Low"

    orders.loc[
        orders["risk_score"] >= high_threshold,
        "risk_band"
    ] = "High"

    orders.loc[
        (orders["risk_score"] >= medium_threshold) &
        (orders["risk_score"] < high_threshold),
        "risk_band"
    ] = "Medium"

    logger.info(f"High Risk %: {round((orders['risk_band']=='High').mean()*100,2)}%") 
    logger.info(f"Medium Risk %: {round((orders['risk_band']=='Medium').mean()*100,2)}%") 
    logger.info(f"Low Risk %: {round((orders['risk_band']=='Low').mean()*100,2)}%")

# ---------------------------------
# TOP 3 RISK REASONS
# ----------------------------------

    def top_reasons(row):
        active_signals = [
            col for col in weights.keys() 
            if row[col] > 0
        ]

        ranked = sorted(
            active_signals, 
            key=lambda x: weights[x], 
            reverse=True
            )
        return ", ".join(ranked[:3])

    orders["top_3_risk_reasons"] = orders.apply(top_reasons, axis=1)

    orders["top_3_risk_reasons"] = orders["top_3_risk_reasons"].fillna("none")
    
# -----------------------------    
# RECOMMENDED ACTIONS 
# ----------------------------,,


    def recommend_action(score):

        if score >= 85:
            return "Manual verification + customer call"
        
        elif score >= 70:
            return "Payment re-verification"
        
        elif score >= 60:
            return "Soft review / Monitoring"
        
        else:
            return "Monitor"

    orders["recommended_action"] = orders["risk_score"].apply(recommend_action)

# ===================
# EVIDENCE FIELDS
# ===================

    orders["evidence_high_discount_pct"] = orders["coupon_discount_pct"] 
    orders["evidence_payment_failures"] = orders["payment_fail_count_before_success"] 
    orders["evidence_device_reuse"] = orders["device_reuse_count"] 
    orders["evidence_pincode_reuse"] = orders["pincode_reuse_count"] 
    orders["evidence_refund_ratio"] = orders["refund_ratio"] 
    orders["evidence_total_qty"] = orders["total_qty"] 
    
# =======================================
# Check Required colmns for (OUTPUT 1 )
# =======================================

    required_output1_cols = [
        "order_id","user_id","session_id","order_ts",
        "gross_amount","discount_amount","net_amount",
        "payment_method","coupon_id","coupon_discount_pct",
        "item_count","total_qty","top_category",
        "shipping_pincode","shipping_city_tier"
    ]

    missing_cols = [
        col for col in required_output1_cols if col not in orders.columns
    ]

    assert len(missing_cols) == 0, f"Missing required columns: {missing_cols}"

    
# =================================
# FINAL DATA VALIDATION CHECK
# =================================

    duplicate_orders = orders["order_id"].duplicated().sum()

    if duplicate_orders > 0:

        logger.warning(f"{duplicate_orders} duplicate order_id rows found. Fixing...")

    orders = (
        orders
        .sort_values("order_ts") 
        .drop_duplicates(subset="order_id", keep="first")
    )

    logger.info("Duplicates removed successfully")

    logger.info("Final validation passed: one row per order confirmed")


    high_count = (orders["risk_band"] == "High").sum()
    high_pct = (orders["risk_band"] == "High").mean() * 100

   
    logger.info(f"High Risk Orders Count: {high_count}")
    logger.info(f"High Risk Percentage: {round(high_pct,2)}%")

    logger.info(f"Total Orders After Feature Engineering: {len(orders)}")

    flag_columns = [
        "late_night_order_flag",
        "high_discount_flag",
        "cod_flag",
        "device_reuse_flag",
        "shared_ip_flag",
        "high_session_burst_flag",
        "pincode_reuse_flag",  
        "qty_outlier_flag",
        "payment_fail_flag",
        "order_value_zscore_by_category",
        "new_user_flag",
        "high_user_rto_flag",
        "pincode_mismatch_flag",
        "high_refund_ratio",
        "high_user_refund_flag",
        "multi_coupon_user_flag"
    ]

    orders[flag_columns] = orders[flag_columns].astype(int)

    orders = orders.sort_values(["user_id","order_ts"])
    orders = orders.reset_index(drop=True)
    dataset["orders"] = orders

    return dataset

# ========================================================
# ================= EXECUTIVE LAYER ======================
# ========================================================

def build_executive_layer(dataset):

    logger.info("STEP 10: Building Executive Monitoring Layer")

    orders = dataset["orders"].copy()

    # -------------------------------------------
    # 1️ LOSS EVENT FLAG 
    # Fraud = Refund OR RTO
    # -------------------------------------------

    orders["loss_event_flag"] = (
        (orders["total_refund_amount"] > 0) |
        (orders["rto_flag"] == True)
    ).astype(int)

    # -------------------------------------------
    # 2️ MODEL HIGH RISK FLAG (Prediction)
    # -------------------------------------------

    orders["model_high_risk_flag"] = (
        orders["risk_band"] == "High"
    ).astype(int)

    # -------------------------------------------
# INVESTIGATION PRECISION PROXY
# % of flagged orders that actually had fraud
# -------------------------------------------

    flagged_orders = orders["model_high_risk_flag"] == 1

    true_fraud = (
        (orders["loss_event_flag"] == 1) &
        flagged_orders
    )

    precision_proxy = (
        true_fraud.sum() /
        flagged_orders.sum()
    ) if flagged_orders.sum() else 0.0

    orders["investigation_precision_proxy"] = precision_proxy

    logger.info(f"Investigation Precision Proxy: {round(precision_proxy*100,2)}%")

   
    dataset["investigation_precision_proxy"] = precision_proxy

    # -------------------------------------------
    # 3️ Preventable Loss Logic
    # Only actual fraud tht model flagged High
    # -------------------------------------------

    orders["preventable_loss"] = np.where(
        (orders["loss_event_flag"] == 1) &
        (orders["model_high_risk_flag"] == 1),
        orders["net_amount"],
        0
    )

    # ============================================
    # NORTH STAR METRIC
    # Estimated Preventable Fraud Loss (₹)
    # ============================================

    total_preventable_loss = orders["preventable_loss"].sum()

    dataset["north_star_metric"] = total_preventable_loss

    logger.info(f"Estimated Preventable Loss (North Star): ₹{round(total_preventable_loss,2)}")

 # ======================================
# FRAUD DENSITY SCORE
# ======================================

    fraud_density = orders["model_high_risk_flag"].mean() * 100

    orders["fraud_density_score"] = fraud_density

# # =================================================
# # MONTHLY LOSS SUMMARY
# # =================================================

# def build_monthly_loss_summary(dataset):

#     logger.info("STEP 11: Building Monthly Loss Summary")

#     orders = dataset["orders"].copy()

#     orders["order_month"] = orders["order_ts"].dt.to_period("M").astype(str)

#     monthly_summary = (
#         orders.groupby("order_month")
#         .agg(
#             total_orders=("order_id","count"),
#             total_revenue=("net_amount","sum"),
#             total_refunds=("total_refund_amount","sum"),
#             total_loss_exposure=("total_loss_exposure","sum"),
#             high_risk_orders=("risk_band", lambda x: (x=="High").sum())
#         )
#         .reset_index()
#     )

#     monthly_summary["high_risk_ratio"] = (
#         monthly_summary["high_risk_orders"] /
#         monthly_summary["total_orders"]
#     )

#     dataset["monthly_loss_summary"] = monthly_summary

#     logger.info("Monthly Loss Summary created")

#     return dataset

# # =================================================
# # EXECUTIVE KPI SUMMARY
# # =================================================

# def build_executive_kpi_summary(dataset):

#     logger.info("STEP 12: Building Executive KPI Summary")

#     orders = dataset["orders"]

#     total_orders = len(orders)

#     total_loss = orders["total_loss_exposure"].sum()

#     high_risk_orders = (orders["risk_band"] == "High").sum()

#     high_risk_loss = orders.loc[
#         orders["risk_band"]=="High",
#         "total_loss_exposure"
#     ].sum()

#     avg_risk_score = orders["risk_score"].mean()

#     executive_summary = pd.DataFrame({

#         "total_orders":[total_orders],

#         "high_risk_orders":[high_risk_orders],

#         "high_risk_ratio":[
#             high_risk_orders / total_orders
#         ],

#         "total_loss_exposure":[total_loss],

#         "high_risk_loss_exposure":[high_risk_loss],

#         "estimated_preventable_loss":[
#             high_risk_loss * 0.7
#         ],

#         "avg_risk_score":[
#             round(avg_risk_score,2)
#         ]
#     })

#     dataset["executive_kpi_summary"] = executive_summary

#     logger.info("Executive KPI Summary created")
      
    dataset["orders"] = orders
    logger.info("Executive Monitoring Layer generated successfully")
        
    return dataset
    
# ========================================================
# ==================== OUTPUT LAYER ======================
# ========================================================


def build_outputs(dataset):

    logger.info("STEP 13: Building final analytical outputs")

    orders = dataset["orders"].copy()

# ====================================
# OUTPUT 1: fact_orders_enriched.csv
# ====================================

    fact_orders_columns = [
          
         # Core Order Fields
        "order_id",
        "user_id",
        "session_id",
        "order_ts",
        "gross_amount",
        "discount_amount",
        "net_amount",
        "payment_method",
        "coupon_id",
        "coupon_discount_pct",
        "item_count",
        "total_qty",
        "top_category",
        "shipping_pincode",
        "shipping_city_tier",
        "payment_fail_count_before_success",
        "device_reuse_count",
        "pincode_reuse_count",

        "risk_score",
        "risk_band",
        "fraud_signal_count",

        # Fraud Signals
         
        "late_night_order_flag",
        "high_discount_flag",
        "cod_flag",
        "device_reuse_flag",
        "shared_ip_flag",
        "high_session_burst_flag",
        "pincode_reuse_flag",
        "qty_outlier_flag",
        "payment_fail_flag",
        "order_value_zscore_by_category",
        "new_user_flag",
        "rto_flag",
        "high_user_rto_flag",
        "pincode_mismatch_flag",
        "high_refund_ratio",
        "high_user_refund_flag",
        "multi_coupon_user_flag",

    ]
    
    # Validate columns exist

    missing_cols = [col for col in fact_orders_columns if col not in orders.columns]
    if missing_cols:
        raise ValueError(f"Missing required columns: {missing_cols}")

    fact_orders_enriched = orders[fact_orders_columns].copy()
    
    fact_orders_enriched = fact_orders_enriched.sort_values("order_ts")

    fact_orders_enriched.to_csv(
        os.path.join(OUTPUT_PATH, "fact_orders_enriched.csv"),
        index=False
    ) 

    logger.info("fact_orders_enriched.csv generated successfully")


# ====================================
# OUTPUT 2: fact_user_risk_weekly.csv
# ====================================
    orders_weekly = orders.copy()

    orders_weekly["week_start"] = (
        orders_weekly["order_ts"]
        .dt.to_period("W")
        .apply(lambda r: r.start_time)
    )
    
    fact_user_risk_weekly = (
        orders_weekly.groupby(["user_id", "week_start"])
        .agg(
            orders_count=("order_id", "count"),

            net_revenue=("net_amount", "sum"),

            refunds_count=("total_refund_amount", lambda x: (x > 0).sum()),

            refund_amount=("total_refund_amount", "sum"),
            
            coupon_orders_count=("coupon_id", lambda x: x.notna().sum()),

            avg_discount_pct=("coupon_discount_pct", "mean"),

            cod_orders_count=("cod_flag", "sum"),

            rto_count=("rto_flag", "sum"),

            payment_failures_count=("payment_fail_count_before_success", "sum"),

            risk_score_avg=("risk_score", "mean")
        )  
        .reset_index() 
    ) 

    fact_user_risk_weekly.to_csv(
        os.path.join(OUTPUT_PATH, "fact_user_risk_weekly.csv"),
        index=False
    )

    logger.info("fact_user_risk_weekly.csv generated successfully")


# ====================================
# OUTPUT 3: investigation_queue.csv
# ====================================

    investigation_queue = orders[
        orders["risk_band"].isin(["High", "Medium"])
    ].copy()

    investigation_queue = investigation_queue.sort_values(
        ["risk_score"],
        ascending=False
    )[
        [
            "order_id",
            "risk_score",
            "risk_band",
            "top_3_risk_reasons",
            "recommended_action",
            "device_reuse_count",
            "pincode_reuse_count",
            "coupon_discount_pct",
            "payment_fail_count_before_success",
            "refund_ratio",
            "total_qty",
            "evidence_high_discount_pct",
            "evidence_payment_failures",
            "evidence_device_reuse",
            "evidence_pincode_reuse",
            "evidence_refund_ratio",
            "evidence_total_qty"
        ]
    ]

    if investigation_queue.empty:
       logger.warning("No orders qualified for investigation queue.")
    else:
       logger.info(f"Investigation queue size: {len(investigation_queue)}")

    investigation_queue["priority_rank"] = np.arange(
        1,
        len(investigation_queue) + 1
    )

    investigation_queue.to_csv(
        os.path.join(OUTPUT_PATH, "investigation_queue.csv"),
        index=False
    )
  
    logger.info(" investigation_queue.csv generated successfully")

    logger.info("All required analytical outputs generated successfully")
           
    return dataset

# ==========================================
# DYNAMIC README GENERATOR (PROJECT LEVEL)
# ==========================================

def generate_readme():

    logger.info("Generating dynamic README documentation")

    fact_orders = pd.read_csv(os.path.join(OUTPUT_PATH,"fact_orders_enriched.csv"))
    user_weekly = pd.read_csv(os.path.join(OUTPUT_PATH,"fact_user_risk_weekly.csv"))
    investigation_queue = pd.read_csv(os.path.join(OUTPUT_PATH,"investigation_queue.csv"))

    # ===============================
    # Dataset statistics
    # ===============================

    total_orders = len(fact_orders)
    total_users = fact_orders["user_id"].nunique()

    high_risk = (fact_orders["risk_band"]=="High").sum()
    medium_risk = (fact_orders["risk_band"]=="Medium").sum()
    low_risk = (fact_orders["risk_band"]=="Low").sum()

    fraud_density = round((high_risk/total_orders)*100,2)

    investigation_size = len(investigation_queue)

    # ===============================
    # Financial exposure
    # ===============================

    if "total_loss_exposure" in fact_orders.columns:
        total_loss = fact_orders["total_loss_exposure"].sum()
    else:
        total_loss = 0

    preventable_loss = total_loss * 0.7

    # ===============================
    # Fraud signal statistics
    # ===============================

    fraud_signals = [
        "late_night_order_flag",
        "high_discount_flag",
        "cod_flag",
        "device_reuse_flag",
        "shared_ip_flag",
        "high_session_burst_flag",
        "pincode_reuse_flag",
        "qty_outlier_flag",
        "payment_fail_flag",
        "order_value_zscore_by_category",
        "new_user_flag",
        "high_user_rto_flag",
        "pincode_mismatch_flag",
        "high_refund_ratio",
        "high_user_refund_flag",
        "multi_coupon_user_flag"
    ]

    signal_stats = []

    for col in fraud_signals:
        if col in fact_orders.columns:
            pct = round(fact_orders[col].mean()*100,2)
            signal_stats.append(f"{col} : {pct}% of orders")

    signal_section = "\n".join(signal_stats)

    # ===============================
    # README CONTENT
    # ===============================
# ==================
# README GENERATION
# ==================

def format_money(value):
    try:
        return f"₹{round(float(value), 2):,.2f}"
    except Exception:
        return "₹0.00"


def format_number(value):
    try:
        return f"{int(value):,}"
    except Exception:
        return str(value)


def generate_project_structure_text():
    return """
KomalKaur_Capstone_FraudMonitoring/
│
├── data/
│   ├── fact_orders_enriched.csv
│   ├── fact_user_risk_weekly.csv
│   └── investigation_queue.csv
│
├── etl/
│   └── etl_pipeline.py
│
├── analysis/
│   └── analysis.ipynb
│
├── dashboard/
│   └── fraud_monitoring_dashboard.twbx
│
├── final_story/
│   └── Final_memo.pdf
│
└── README.md
""".strip()


def generate_readme():
    """
    Generates README.md automatically after ETL outputs are created.
    README will be saved in BASE_DIR.
    """

    logger.info("Generating README.md")

    # ------------------
    # Read output files
    # ------------------

    fact_orders_path = os.path.join(BASE_DIR, "data", "fact_orders_enriched.csv")
    user_weekly_path = os.path.join(BASE_DIR, "data", "fact_user_risk_weekly.csv")
    investigation_path = os.path.join(BASE_DIR, "data", "investigation_queue.csv")

    orders_df = pd.DataFrame()
    user_weekly_df = pd.DataFrame()
    investigation_df = pd.DataFrame()

    if os.path.exists(fact_orders_path):
        orders_df = pd.read_csv(fact_orders_path)

    if os.path.exists(user_weekly_path):
        user_weekly_df = pd.read_csv(user_weekly_path)

    if os.path.exists(investigation_path):
        investigation_df = pd.read_csv(investigation_path)

    # ------------------
    # Basic metrics
    # ------------------

    total_orders = len(orders_df) if not orders_df.empty else 0

    if not orders_df.empty and "user_id" in orders_df.columns:
        total_users = orders_df["user_id"].nunique()
    else:
        total_users = 0

    # ------------------
    # Risk band metrics
    # ------------------

    high_risk = 0
    medium_risk = 0
    low_risk = 0

    risk_band_col = None

    for col in orders_df.columns:
        if col.lower() in ["risk_band", "risk band", "riskband"]:
            risk_band_col = col
            break

    if risk_band_col:
        risk_series = orders_df[risk_band_col].astype(str).str.lower().str.strip()

        high_risk = int((risk_series == "high").sum())
        medium_risk = int((risk_series == "medium").sum())
        low_risk = int((risk_series == "low").sum())

    if total_orders > 0:
        fraud_density = round((high_risk / total_orders) * 100, 2)
    else:
        fraud_density = 0

    investigation_size = len(investigation_df) if not investigation_df.empty else high_risk + medium_risk

    # ------------------
    # Financial metrics
    # ------------------

    total_loss = 0
    preventable_loss = 0

    possible_loss_cols = [
        "total_loss_exposure",
        "loss_exposure",
        "estimated_loss_exposure",
        "fraud_loss",
        "refund_loss_exposure",
        "net_amount"
    ]

    loss_col = None

    for col in possible_loss_cols:
        if col in orders_df.columns:
            loss_col = col
            break

    if loss_col:
        total_loss = orders_df[loss_col].fillna(0).sum()

        if risk_band_col:
            high_risk_loss = orders_df[
                orders_df[risk_band_col].astype(str).str.lower().str.strip() == "high"
            ][loss_col].fillna(0).sum()

            preventable_loss = high_risk_loss * 0.70
        else:
            preventable_loss = total_loss * 0.70

    # ------------------
    # Fraud signal section
    # ------------------

    signal_columns = []

    possible_signal_keywords = [
        "flag",
        "risk",
        "abuse",
        "failure",
        "device",
        "coupon",
        "cod",
        "rto",
        "discount"
    ]

    if not orders_df.empty:
        for col in orders_df.columns:
            col_lower = col.lower()
            if any(keyword in col_lower for keyword in possible_signal_keywords):
                signal_columns.append(col)

    if signal_columns:
        signal_section = "\n".join([f"- `{col}`" for col in signal_columns[:20]])
    else:
        signal_section = "- Coupon abuse flag\n- Payment failure flag\n- COD risk flag\n- Device reuse flag\n- New user risk flag"

    # ------------------
    # Dataset summary
    # ------------------

    dataset_summary_lines = []

    if os.path.exists(fact_orders_path):
        dataset_summary_lines.append(f"- `data/fact_orders_enriched.csv`: {len(orders_df):,} rows, {len(orders_df.columns):,} columns")

    if os.path.exists(user_weekly_path):
        dataset_summary_lines.append(f"- `data/fact_user_risk_weekly.csv`: {len(user_weekly_df):,} rows, {len(user_weekly_df.columns):,} columns")

    if os.path.exists(investigation_path):
        dataset_summary_lines.append(f"- `data/investigation_queue.csv`: {len(investigation_df):,} rows, {len(investigation_df.columns):,} columns")

    if not dataset_summary_lines:
        dataset_summary_lines.append("- Output CSV files will be generated after running the ETL pipeline.")

    dataset_summary_text = "\n".join(dataset_summary_lines)

    # ------------------
    # README content
    # ------------------

    readme_lines = [

"# Fraud / Anomaly Monitoring & Investigation System",
"",
"## Author",
"",
"Komal Kaur",
"",
"---",
"",
"## Project Objective",
"",
"Build a fraud monitoring framework for an e-commerce platform.",
"",
"The system identifies suspicious behavior such as:",
"",
"- Coupon abuse",
"- Repeated payment failures",
"- COD return-to-origin losses",
"- Suspicious device or location reuse",
"- Shared device activity",
"",
"The system prioritizes risky transactions for investigation and supports fraud monitoring decisions.",
"",
"---",
"",
"## North Star Metric",
"",
"### Estimated Fraud Loss Prevented (₹)",
"",
"```text",
"Preventable Loss = High Risk Loss Exposure × 70%",
"```",
"",
"This metric links fraud detection directly with financial impact.",
"",
"---",
"",
"## Dataset Summary",
"",
"| Metric | Value |",
"|---|---:|",
f"| Total Orders Processed | {format_number(total_orders)} |",
f"| Total Users | {format_number(total_users)} |",
f"| High Risk Orders | {format_number(high_risk)} |",
f"| Medium Risk Orders | {format_number(medium_risk)} |",
f"| Low Risk Orders | {format_number(low_risk)} |",
f"| Fraud Density (%) | {fraud_density}% |",
f"| Investigation Queue Size | {format_number(investigation_size)} |",
"",
"---",
"",
"## Financial Exposure",
"",
"| Metric | Value |",
"|---|---:|",
f"| Total Fraud Loss Exposure | {format_money(total_loss)} |",
f"| Estimated Preventable Loss (70% assumption) | {format_money(preventable_loss)} |",
"",
"> Preventable loss is estimated using a 70% prevention assumption on high-risk loss exposure.",
"",
"---",
"",
"## Fraud Signal Engineering",
"",
"Fraud signals used in the scoring system:",
"",
signal_section,
"",
"---",
"",
"## Risk Scoring Model",
"",
"Each order receives a fraud risk score between 0 and 100.",
"",
"### Risk Bands",
"",
"| Risk Band | Meaning | Recommended Action |",
"|---|---|---|",
"| Low Risk | Normal customer behavior | Allow |",
"| Medium Risk | Suspicious behavior | Monitor / Payment re-verification |",
"| High Risk | Strong fraud indicators | Manual verification + customer call |",
"",
"Orders in the High Risk category are prioritized for investigation.",
"",
"---",
"",
"## Curated Datasets",
"",
"### `fact_orders_enriched.csv`",
"",
"Transaction-level dataset with fraud signals, risk score, and risk band.",
"",
"### `fact_user_risk_weekly.csv`",
"",
"Weekly aggregation of user risk behaviour.",
"",
"### `investigation_queue.csv`",
"",
"Ranked operational queue of suspicious orders for investigation.",
"",
"---",
"",
"## Generated Dataset Files",
"",
dataset_summary_text,
"",
"---",
"",
"## ETL Pipeline",
"",
"The ETL pipeline performs:",
"",
"1. Data extraction from raw datasets",
"2. Schema validation",
"3. Data quality audit",
"4. Missing value handling",
"5. Duplicate resolution",
"6. Fraud signal engineering",
"7. Risk score calculation",
"8. Investigation queue generation",
"9. Executive monitoring metrics",
"",
"### Pipeline Execution Command",
"",
"```bash",
"python etl/etl_pipeline.py",
"```",
"",
"---",
"",
"## Key Fraud Patterns Identified",
"",
"### Coupon Abuse",
"",
"Multiple users exploiting high-discount promotions.",
"",
"### Payment Failure Behavior",
"",
"Repeated payment failures before success may indicate card testing.",
"",
"### COD Return-to-Origin Risk",
"",
"Cash on Delivery orders sometimes lead to logistics losses.",
"",
"### New User Fraud",
"",
"New accounts tend to show higher fraud probability.",
"",
"### Shared Device Activity",
"",
"Multiple accounts ordering from the same device may indicate fraud rings.",
"",
"---",
"",
"## Dashboard",
"",
"The fraud monitoring dashboard contains four analytical views:",
"",
"### 1. Executive Summary",
"",
"- Refund loss exposure",
"- RTO rate",
"- Payment failure rate",
"- Coupon abuse rate",
"- Estimated preventable fraud loss",
"- Total flagged orders",
"",
"### 2. Fraud Drivers & Patterns",
"",
"- Fraud loss / exposure by category",
"- Risk distribution by payment method",
"- Coupon abuse patterns",
"- Device and payment risk patterns",
"",
"### 3. Investigation Queue",
"",
"- Filter by risk band, city tier, channel, and coupon",
"- Searchable table with order ID",
"- Top fraud reasons",
"- Recommended action",
"",
"### 4. Controls & Impact",
"",
"- Projected prevented loss scenario",
"- Expected manual review volume",
"- Experiment plan summary",
"- Control strategy and success threshold",
"",
"---",
"",
"## Technology Stack",
"",
"- Python",
"- Pandas",
"- NumPy",
"- Logging",
"- Tableau",
"- Business Analytics",
"- Fraud Risk Scoring",
"",
"---",
"",
"## Project Structure",
"",
"```text",
generate_project_structure_text(),
"```",
"",
"---",
"",
"## Recommended Actions",
"",
"- Manual verification for high-risk orders",
"- Payment re-verification for suspicious payment behavior",
"- Coupon device limits to reduce coupon abuse",
"- COD OTP verification to reduce fake COD orders",
"- Continuous monitoring of payment failure and device reuse patterns",
"",
"---",
"",
"## How to Run",
"",
"1. Clone or download this repository.",
"2. Install required Python libraries.",
"3. Run the ETL pipeline.",
"4. Open the Tableau workbook.",
"5. Review the four dashboard views.",
"",
"```bash",
"pip install pandas numpy",
"python etl/etl_pipeline.py",
"```",
"",
"---",
"",
"## Disclaimer",
"",
"This project is created for academic and portfolio purposes.",
"",
"Any sensitive customer information should be anonymized before uploading to GitHub.",
]

    readme_path = os.path.join(BASE_DIR, "README.md")

    with open(readme_path, "w", encoding="utf-8") as f:
        f.write("\n".join(readme_lines))

    logger.info(f"README generated successfully at {readme_path}")

# ==================
# MAIN PIPELINE
# ==================

def run_pipeline():
    try:
        start_time = time.time()
        logger.info("ETL Pipeline Started")

        dataset = extract()
        validate_schema(dataset)
        audit_dataset(dataset) 
        dataset = clean_data(dataset)
        dataset = feature_engineering(dataset)
        dataset = build_executive_layer(dataset)
        #dataset = build_monthly_loss_summary(dataset)
        #dataset = build_executive_kpi_summary(dataset)
        dataset = build_outputs(dataset)
      

        generate_readme()

        #  PIPELINE METRICS (Add here)
        logger.info("PIPELINE METRICS")
        logger.info(f"Users: {len(dataset['users'])}")
        logger.info(f"Orders: {len(dataset['orders'])}")
        logger.info(f"Payments: {len(dataset['payments'])}")
        logger.info(f"Refunds: {len(dataset['refunds'])}")


        end_time = time.time()
        logger.info(f"ETL Pipeline Completed Successfully in {round(end_time - start_time, 2)} seconds")

    except Exception as e:
        logger.exception("Pipeline failed")
        raise

if __name__ == "__main__":
   run_pipeline()   

 

 



