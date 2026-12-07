# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC #Importing Libraries

# COMMAND ----------

# DBTITLE 1,Comprehensive null check across all tables
# Comprehensive null check across all 4 raw source tables
import pandas as pd

tables = {
    'products':  spark.table('shop_perfomance.default.products').toPandas(),
    'customers': spark.table('shop_perfomance.default.customers').toPandas(),
    'orders':    spark.table('shop_perfomance.default.orders').toPandas(),
    'payments':  spark.table('shop_perfomance.default.payments').toPandas(),
}

for name, tbl in tables.items():
    total_rows = len(tbl)
    nulls = tbl.isnull().sum()
    nulls = nulls[nulls > 0].sort_values(ascending=False)
    
    print(f"{'=' * 60}")
    print(f"{name.upper()}  ({total_rows:,} rows, {tbl.shape[1]} columns)")
    print(f"{'=' * 60}")
    
    if len(nulls) == 0:
        print("  No nulls found ✅")
    else:
        for col, count in nulls.items():
            pct = (count / total_rows) * 100
            print(f"  {col:20s}: {count:>6,} nulls  ({pct:.2f}%)")
            # Show sample rows where this column is null
            null_rows = tbl[tbl[col].isnull()].head(5)
            print(f"    Sample rows with null in '{col}':")
            for idx, row in null_rows.iterrows():
                print(f"      Row {idx}: {dict(row)}")
            print()
    print()

# COMMAND ----------

# DBTITLE 1,Check City state across all dataframes
# Check City column in all in-memory versions
print("=" * 60)
print("CITY COLUMN STATE ACROSS DATAFRAMES")
print("=" * 60)

for name in ['customers', 'customers_pd', 'df']:
    try:
        tbl = eval(name)
        if hasattr(tbl, 'isnull') and 'City' in tbl.columns:
            nulls = tbl['City'].isnull().sum()
            uncats = (tbl['City'] == 'Uncategorized').sum()
            print(f"\n{name}: {len(tbl):,} rows")
            print(f"  Nulls:          {nulls}")
            print(f"  'Uncategorized': {uncats}")
            print(f"  Unique values:  {sorted(tbl['City'].dropna().unique().tolist())}")
        else:
            print(f"\n{name}: no City column or not a DataFrame")
    except Exception as e:
        print(f"\n{name}: not available ({e})")

# COMMAND ----------

import pandas as pd
import numpy as np
df=spark.table("shop_perfomance.default.products")
products=df
display(products)

# COMMAND ----------

products=df.toPandas()
products.shape


# COMMAND ----------

#checking the summary of the table
products.info()

# COMMAND ----------

#checking stats of numerical columns
products.describe()

# COMMAND ----------

#counting the number of unique products
products['ProductName'].value_counts()
       

# COMMAND ----------

#counting the number of products in each category
products['Category'].value_counts()

# COMMAND ----------

#finding the lowest price
products.min()

# COMMAND ----------

#finding the highest price
products.max()

# COMMAND ----------

#finding the average price
products['UnitPrice'].mean()

# COMMAND ----------

#checking for null values
products.isnull().sum()

# COMMAND ----------

# MAGIC %md
# MAGIC #2.Customers table

# COMMAND ----------

import pandas as pd
import numpy as np

# COMMAND ----------



# COMMAND ----------


customers=spark.table("shop_perfomance.default.customers").toPandas()
df=customers
display(customers)

# COMMAND ----------

type(customers)

# COMMAND ----------

customers.shape


# COMMAND ----------

#whole table summary
customers.info()

# COMMAND ----------

import pandas as pd

#coverting Dtype for Signup date from object to datetime
customers["SignupDate"]=pd.to_datetime(customers["SignupDate"])
customers.info()



# COMMAND ----------

# DBTITLE 1,Create AgeBucket using pandas np.where()
import numpy as np

# Fill Age nulls with median
median_age = int(customers['Age'].median())
customers['Age'] = customers['Age'].fillna(median_age)
customers['Age'] = customers['Age'].astype(int)

# Create AgeBucket using numpy where — vectorized pandas approach
customers['AgeBucket'] = np.where(customers['Age'] <= 25, 'Youth',
                             np.where(customers['Age'] <= 35, 'Young Adults',
                             np.where(customers['Age'] <= 45, 'Adults',
                             np.where(customers['Age'] <= 55, 'Middle-Aged',
                                      'Pensioners'))))

# Fill City nulls with 'Uncategorized'
customers['City'] = customers['City'].fillna('Uncategorized')

# Show distribution
print("AgeBucket distribution:")
print(customers["AgeBucket"].value_counts())
print(f"\nNull ages remaining: {customers['Age'].isna().sum()}")
print(f"City nulls remaining: {customers['City'].isna().sum()}")
customers.info()

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Observations
# MAGIC %md
# MAGIC ####Observations
# MAGIC The Age column has 180 null values (1.8% of 10,000 rows). We fill these with the median age to preserve all rows, then create an AgeBucket column for grouping. The City column also has null values — we replace those with "Uncategorized". PaymentDate nulls (35 rows) are kept as NaT rather than dropping the rows, maintaining the full 50,000-row dataset.

# COMMAND ----------

#checking the first 10 rows
customers.head(10)

# COMMAND ----------

#showing the last 10 rows
customers.tail(10)

# COMMAND ----------

customers["City"].unique()

# COMMAND ----------

customers["City"]=customers["City"].str.strip().str.title()
customers["City"]=customers["City"].replace ({'mashad':'mashhad'})
print(customers["City"].unique())

# COMMAND ----------

#Replacing null values on City column with Uncategorized
customers["City"]=customers["City"].fillna("Uncategorized")
customers.info()
customers["City"].value_counts().tail(10)




# COMMAND ----------

customers["City"].unique()

# COMMAND ----------

customers["Age"]=customers["Age"].fillna(customers["Age"].median())
customers["Age"]

# COMMAND ----------

#to confirm no nulls left
customers.isnull().sum()

# COMMAND ----------

#checking for duplicates
customers['CustomerID'].duplicated().sum()

# COMMAND ----------

#checking for null values
customers.isnull().sum()

# COMMAND ----------

#finding out our youngest customer
customers["Age"].min()

# COMMAND ----------

#finding out our oldest customer
customers["Age"].max()

# COMMAND ----------

#counting the number of customers per city
customers["City"].value_counts()

# COMMAND ----------

#counts how mant customers are in each segment
customers["CustomerSegment"].value_counts()

# COMMAND ----------

#counts the number of customers per year
customers["SignupDate"]=pd.to_datetime(customers["SignupDate"])
customers["SignupDate"].dt.year.value_counts().sort_index()

# COMMAND ----------

# MAGIC %md
# MAGIC #3.Orders Table

# COMMAND ----------

import pandas as pd
orders=spark.table("shop_perfomance.default.orders")
df=orders
display(orders)

# COMMAND ----------

orders=df.toPandas()
#covert spark to pandas
orders.shape
#gives number of rows and columns


# COMMAND ----------



# COMMAND ----------

#checking statostical summary of numerical columns
orders.describe()

# COMMAND ----------

orders.duplicated().sum()


# COMMAND ----------

#checking for duplicates on order id -specifically
orders["OrderID"].duplicated().sum()

# COMMAND ----------

orders=orders.drop_duplicates()


# COMMAND ----------

orders["OrderID"].duplicated().sum()

# COMMAND ----------

orders.info()

# COMMAND ----------

# MAGIC %md
# MAGIC ##Observation
# MAGIC #order date is an object

# COMMAND ----------

orders["OrderDate"]=pd.to_datetime(orders["OrderDate"])
orders.info()

# COMMAND ----------



# COMMAND ----------

#checking the number of orders per year
orders['OrderDate']=pd.to_datetime(orders['OrderDate'])
print(orders['OrderDate'].min(),orders['OrderDate'].max())
orders['OrderDate'].dt.year.value_counts().sort_index()


# COMMAND ----------

#creating a new column YearMonth
orders['YearMonth']=orders['OrderDate'].dt.to_period('M')
orders['YearMonth'].value_counts().sort_index().tail(5)

# COMMAND ----------

#checking the statistics of numerical columns
orders['Quantity'].describe()


# COMMAND ----------

#counting how many status are there and how many time do they appear
orders['Status'].value_counts()

# COMMAND ----------

#counting how many payment methods are there and how many time do they appear
orders['PaymentMethod'].value_counts()

# COMMAND ----------

# MAGIC %md
# MAGIC #4.Payments Table

# COMMAND ----------

import pandas as pd
import numpy as np
payments=spark.table('shop_perfomance.default.payments')
df=payments
display(payments)


# COMMAND ----------

#checking the data types
payments_pd.info()

# COMMAND ----------

#Checking for nulls on payment date
payments_pd=payments.toPandas()
payments_pd["PaymentDate"].isnull().sum()

# COMMAND ----------

# DBTITLE 1,Check payments_pd info (keep all rows)
# Keep all 50,000 rows — do not drop null PaymentDate
payments_pd.info()
                           
                    
                           

# COMMAND ----------

#converting the spark dataframe to pandas
payments=df.toPandas()
payments.shape

# COMMAND ----------

#counting the number of records in each status
payments['PaymentStatus'].value_counts()

# COMMAND ----------

#checking for the duplicates on payment id
payments['PaymentID'].duplicated().sum()

# COMMAND ----------

#Checking the number of duplicates on order id
payments['OrderID'].duplicated().sum()

# COMMAND ----------

#Checking for null values on payment date
payments['PaymentDate'].isnull().sum()

# COMMAND ----------

payments_pd["PaymentDate"]=pd.to_datetime(payments_pd["PaymentDate"])
payments_pd.info()

# COMMAND ----------

# MAGIC %md
# MAGIC ##Joining the tables

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Join 1: Orders + Products
# Join 1: Orders + Products (to get UnitPrice, Category)
import pandas as pd

# Load and clean orders
orders = spark.table("shop_perfomance.default.orders").toPandas()
orders['OrderDate'] = pd.to_datetime(orders['OrderDate'], errors='coerce')
orders['Quantity'] = orders['Quantity'].clip(lower=1)
orders['Quantity'] = orders['Quantity'].fillna(orders['Quantity'].median())
orders['Discount'] = orders['Discount'].fillna(0)
orders['PaymentMethod'] = orders['PaymentMethod'].fillna('Unknown')

# Load products
products = spark.table("shop_perfomance.default.products").toPandas()

# Join orders with products on ProductID (left join keeps all orders)
df = orders.merge(products, on='ProductID', how='left')

# Add Revenue column
df['Revenue'] = (df['Quantity'] * df['UnitPrice'] * (1 - df['Discount'])).round().astype(int)

# Fix data types: Quantity and UnitPrice are whole numbers
df['Quantity'] = df['Quantity'].astype(int)
df['UnitPrice'] = df['UnitPrice'].astype(int)

print(f"Orders:              {orders.shape[0]} rows")
print(f"After + products:     {df.shape[0]} rows  ({df.shape[1]} columns)")
display(df.head(10))

# COMMAND ----------

# DBTITLE 1,Join 2: + Customers
# Join 2: + Customers (to get City, CustomerSegment)
# Load and clean customers
customers = spark.table("shop_perfomance.default.customers").toPandas()
customers['Age'] = customers['Age'].fillna(customers['Age'].median()).astype(int)

# Recalculate AgeBucket after median fill (null ages = 41 = Adults)
import numpy as np
customers['AgeBucket'] = np.where(customers['Age'] <= 25, 'Youth',
                          np.where(customers['Age'] <= 35, 'Young Adults',
                          np.where(customers['Age'] <= 45, 'Adults',
                          np.where(customers['Age'] <= 55, 'Middle-Aged',
                                   'Pensioners'))))

customers['City'] = customers['City'].str.strip().str.title()
customers['City'] = customers['City'].replace({'Mashad': 'Mashhad'})
customers['City'] = customers['City'].fillna('Uncategorized')
customers['SignupDate'] = pd.to_datetime(customers['SignupDate'])

# Chain from previous df (orders + products)
df = df.merge(customers, on='CustomerID', how='left')

print(f"After + customers:    {df.shape[0]} rows  ({df.shape[1]} columns)")
display(df.head(10))

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Join 3: + Payments
# Join 3: + Payments (to get PaymentStatus, PaymentDate)
# Load and clean payments
payments = spark.table("shop_perfomance.default.payments").toPandas()
payments = payments.dropna(subset=['PaymentDate'])
payments['PaymentDate'] = pd.to_datetime(payments['PaymentDate'])

# Chain from previous df (orders + products + customers)
df = df.merge(payments, on='OrderID', how='left')

# Fix data types after all joins
# Age, PaymentID, and Year have nulls from unmatched rows — use nullable Int64
df['Age'] = df['Age'].astype('Int64')
df['PaymentID'] = df['PaymentID'].astype('Int64')
df['Year'] = df['Year'].astype('Int64')

print(f"After + payments:    {df.shape[0]} rows  ({df.shape[1]} columns)")
print(f"\nFinal data types:")
print(df.dtypes)
display(df.head(10))

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Check missing values and duplicates
# Check missing values and duplicates across all tables

print("=" * 50)
print("MISSING VALUES")
print("=" * 50)
for name, tbl in [('orders', orders), ('products', products), ('customers', customers), ('payments_pd', payments_pd)]:
    nulls = tbl.isnull().sum()
    nulls = nulls[nulls > 0]
    print(f"\n{name}: {len(tbl)} rows, {tbl.shape[1]} columns")
    if len(nulls) > 0:
        print(nulls)
    else:
        print("  No missing values")

print("\n" + "=" * 50)
print("DUPLICATES")
print("=" * 50)
print(f"\norders: {orders.duplicated().sum()} duplicate rows")
print(f"products: {products.duplicated().sum()} duplicate rows")
print(f"customers: {customers.duplicated().sum()} duplicate rows")
print(f"payments_pd: {payments_pd.duplicated().sum()} duplicate rows")

print("\n" + "=" * 50)
print("KEY COLUMN DUPLICATES")
print("=" * 50)
print(f"\norders[OrderID]: {orders['OrderID'].duplicated().sum()} duplicates")
print(f"products[ProductID]: {products['ProductID'].duplicated().sum()} duplicates")
print(f"customers[CustomerID]: {customers['CustomerID'].duplicated().sum()} duplicates")
print(f"payments_pd[OrderID]: {payments_pd['OrderID'].duplicated().sum()} duplicates")
print(f"payments_pd[PaymentID]: {payments_pd['PaymentID'].duplicated().sum()} duplicates")

print("\n" + "=" * 50)
print("JOINED df (orders + products)")
print("=" * 50)
print(f"\ndf: {df.shape[0]} rows, {df.shape[1]} columns")
print(f"Duplicate rows: {df.duplicated().sum()}")
df_nulls = df.isnull().sum()
df_nulls = df_nulls[df_nulls > 0]
if len(df_nulls) > 0:
    print("Missing values per column:")
    print(df_nulls)
else:
    print("No missing values")

# COMMAND ----------

# DBTITLE 1,Clean orders — keep all 50,000 rows
# Clean orders: remove duplicates and handle missing values
print(f"Before cleaning: {orders.shape[0]} rows, {orders.shape[1]} columns")

# 1. Remove duplicate rows--decided not to drop any rows
orders = orders.drop_duplicates().reset_index(drop=True)
print(f"After removing duplicates: {orders.shape[0]} rows")

# 2. Convert OrderDate to datetime (nulls become NaT — keep all 50,000 rows)
orders['OrderDate'] = pd.to_datetime(orders['OrderDate'])
print(f"After converting OrderDate: {orders.shape[0]} rows (null OrderDate kept as NaT)")

# 3. Handle invalid Quantity (negative values and nulls)
neg_qty = (orders['Quantity'] < 0).sum()
print(f"Negative Quantity values: {neg_qty}")
orders['Quantity'] = orders['Quantity'].clip(lower=1)  # fix negative values
orders['Quantity'] = orders['Quantity'].fillna(orders['Quantity'].median())  # fill nulls

# 4. Fill missing Discount with 0 (the mode)
orders['Discount'] = orders['Discount'].fillna(0)

# 5. Fill missing PaymentMethod with 'Unknown'
orders['PaymentMethod'] = orders['PaymentMethod'].fillna('Unknown')

print(f"\nAfter cleaning: {orders.shape[0]} rows, {orders.shape[1]} columns")
print(f"Remaining nulls: {orders.isnull().sum().sum()}")
print(f"Duplicate rows: {orders.duplicated().sum()}")
print(f"Duplicate OrderIDs: {orders['OrderID'].duplicated().sum()}")
print(f"\nQuantity range: {orders['Quantity'].min()} to {orders['Quantity'].max()}")
orders.info()

# COMMAND ----------

# DBTITLE 1,Clean customers_pd missing values
# Clean customers: handle missing values and fix data quality issues
print(f"Before cleaning: {customers.shape[0]} rows, {customers.shape[1]} columns")
print(f"Nulls before:\n{customers.isnull().sum()}\n")

# 1. Fix City: strip whitespace, title case, fix misspellings, fill nulls
customers['City'] = customers['City'].str.strip().str.title()
customers['City'] = customers['City'].replace({'Mashad': 'Mashhad', 'Tehran': 'Tehran'})
customers['City'] = customers['City'].fillna('Uncategorized')

# 2. Fix Age: fill nulls with median, convert to int
customers['Age'] = customers['Age'].fillna(customers['Age'].median())
customers['Age'] = customers['Age'].astype(int)

# 3. Convert SignupDate to datetime
customers['SignupDate'] = pd.to_datetime(customers['SignupDate'])

print(f"After cleaning: {customers.shape[0]} rows, {customers.shape[1]} columns")
print(f"Remaining nulls: {customers.isnull().sum().sum()}")
print(f"\nCity values:\n{customers['City'].value_counts()}")
print(f"\nAge range: {customers['Age'].min()} to {customers['Age'].max()}")
customers.info()

# COMMAND ----------

# DBTITLE 1,Clean payments_pd missing values
# Clean payments_pd: handle missing values and fix data types
print(f"Before cleaning: {payments_pd.shape[0]} rows, {payments_pd.shape[1]} columns")
print(f"Nulls before:\n{payments_pd.isnull().sum()}\n")

# 1. Convert PaymentDate to datetime (nulls become NaT — keep all 50,000 rows)
payments_pd['PaymentDate'] = pd.to_datetime(payments_pd['PaymentDate'])

# 2. Remove duplicate PaymentIDs if any
dup_payments = payments_pd['PaymentID'].duplicated().sum()
if dup_payments > 0:
    payments_pd = payments_pd.drop_duplicates(subset=['PaymentID']).reset_index(drop=True)

print(f"After cleaning: {payments_pd.shape[0]} rows, {payments_pd.shape[1]} columns")
print(f"Remaining nulls: {payments_pd.isnull().sum().sum()}")
print(f"Duplicate rows: {payments_pd.duplicated().sum()}")
print(f"Duplicate PaymentIDs: {payments_pd['PaymentID'].duplicated().sum()}")
print(f"\nPaymentDate range: {payments_pd['PaymentDate'].min()} to {payments_pd['PaymentDate'].max()}")
print(f"\nPaymentStatus values:\n{payments_pd['PaymentStatus'].value_counts()}")
payments_pd.info()

# COMMAND ----------

# DBTITLE 1,Full join of all four tables + OrderType
# Create a full join of all four tables
# Start with orders, then chain merges with products, customers, and payments

# Convert OrderDate to datetime (in case it wasn't done yet)
orders['OrderDate'] = pd.to_datetime(orders['OrderDate'])

# 1. Merge orders + products (to get ProductName, Category, UnitPrice)
df = orders.merge(products, on='ProductID', how='left')

# 2. Merge with customers (to get Age, City, SignupDate, CustomerSegment)
df = df.merge(customers, on='CustomerID', how='left')

# Drop the 30 rows with CustomerID 999999 (placeholder ID with no customer profile)---I decided to not drop them at the end because I want to keep the data for analysis
df = df[df['CustomerID'] != 999999].reset_index(drop=True)

# 3. Merge with payments_pd (to get PaymentID, PaymentDate, PaymentStatus)
df = df.merge(payments_pd, on='OrderID', how='left')

# 4. Add Revenue column: Quantity * UnitPrice * (1 - Discount)
df['Revenue'] = (df['Quantity'] * df['UnitPrice'] * (1 - df['Discount'])).round().astype(int)

# 5. Fix data types: convert float columns to appropriate integer types
df['Quantity'] = df['Quantity'].astype(int)
df['UnitPrice'] = df['UnitPrice'].astype(int)
df['Age'] = df['Age'].fillna(df['Age'].median()).astype(int)  # fill unmatched with median
df['PaymentID'] = df['PaymentID'].astype('Int64')  # nullable int (some payments unmatched)

# 6. Add OrderType column: classify each order
import numpy as np
df['OrderType'] = np.where(df['Status'] == 'Cancelled', 'Cancelled',
                   np.where(df['Status'] == 'Returned', 'Returned',
                   np.where(df['PaymentStatus'] == 'Failed', 'Unpaid',
                   np.where((df['Status'] == 'Completed') & (df['PaymentStatus'] == 'Paid'), 'Valid',
                            'Other'))))

# 7. Add MonthYear column — null for rows missing OrderDate (Year is NaN)
mask = df['Year'].notna()
df['MonthYear'] = np.nan
df.loc[mask, 'MonthYear'] = df.loc[mask, 'Month'].astype(str) + ' ' + df.loc[mask, 'Year'].astype(int).astype(str)

# 8. Reorder columns for readability
col_order = ['OrderID', 'OrderDate', 'CustomerID', 'CustomerSegment', 'Age', 'AgeBucket', 'City',
             'ProductID', 'ProductName', 'Category', 'UnitPrice',
             'Quantity', 'Discount', 'Revenue',
             'PaymentMethod', 'Status', 'DayName', 'Month', 'Year', 'MonthYear',
             'PaymentID', 'PaymentDate', 'PaymentStatus',
             'SignupDate', 'OrderType']
col_order = [c for c in col_order if c in df.columns]
df = df[col_order]

print(f"Final joined dataset: {df.shape[0]} rows, {df.shape[1]} columns")
print(f"Nulls: {df.isnull().sum().sum()}")
print(f"Duplicate rows: {df.duplicated().sum()}")
print(f"\nColumns: {df.columns.tolist()}")
print(f"\nOrderType distribution:")
print(df['OrderType'].value_counts())
display(df.head(10))

# COMMAND ----------

# DBTITLE 1,Save joined dataset to table (self-contained)
# === Self-contained: load, clean, join, save, verify ===
# This cell does NOT depend on Cell 81 — it builds df from scratch.

import pandas as pd
import numpy as np

# --- Load all 4 raw tables ---
orders = spark.table('shop_perfomance.default.orders').toPandas()
products = spark.table('shop_perfomance.default.products').toPandas()
customers = spark.table('shop_perfomance.default.customers').toPandas()
payments_pd = spark.table('shop_perfomance.default.payments').toPandas()

# --- Clean orders ---
orders = orders.drop_duplicates().reset_index(drop=True)
orders['OrderDate'] = pd.to_datetime(orders['OrderDate'], errors='coerce')
orders['Quantity'] = orders['Quantity'].clip(lower=1).fillna(orders['Quantity'].median())
orders['Discount'] = orders['Discount'].fillna(0)
orders['PaymentMethod'] = orders['PaymentMethod'].fillna('Unknown')
orders['DayName'] = orders['OrderDate'].dt.day_name()
orders['Month'] = orders['OrderDate'].dt.month_name()
orders['Year'] = orders['OrderDate'].dt.year

# --- Clean customers ---
customers['Age'] = customers['Age'].fillna(customers['Age'].median()).astype(int)
customers['AgeBucket'] = np.where(customers['Age'] <= 25, 'Youth',
                          np.where(customers['Age'] <= 35, 'Young Adults',
                          np.where(customers['Age'] <= 45, 'Adults',
                          np.where(customers['Age'] <= 55, 'Middle-Aged',
                                   'Pensioners'))))
customers['City'] = customers['City'].str.strip().str.title()
customers['City'] = customers['City'].replace({'Mashad': 'Mashhad'})
customers['City'] = customers['City'].fillna('Uncategorized')
customers['SignupDate'] = pd.to_datetime(customers['SignupDate'])

# --- Clean products & payments ---
products = products.drop_duplicates().reset_index(drop=True)
payments_pd = payments_pd.drop_duplicates().reset_index(drop=True)
payments_pd['PaymentDate'] = pd.to_datetime(payments_pd['PaymentDate'], errors='coerce')

# --- Full join (left join, keep all rows including CustomerID 999999) ---
df = orders.merge(products, on='ProductID', how='left')
df = df.merge(customers, on='CustomerID', how='left')
df = df.merge(payments_pd, on='OrderID', how='left')

df['Revenue'] = (df['Quantity'] * df['UnitPrice'] * (1 - df['Discount'])).round().astype(int)
df['Quantity'] = df['Quantity'].astype(int)
df['UnitPrice'] = df['UnitPrice'].astype(int)
df['Age'] = df['Age'].fillna(df['Age'].median()).astype(int)
df['City'] = df['City'].fillna('Uncategorized')
df['CustomerSegment'] = df['CustomerSegment'].fillna('Unknown')
df['AgeBucket'] = df['AgeBucket'].fillna('Unknown')
df['PaymentID'] = df['PaymentID'].astype('Int64')
df['Year'] = df['Year'].astype('Int64')

df['OrderType'] = np.where(df['Status'] == 'Cancelled', 'Cancelled',
                   np.where(df['Status'] == 'Returned', 'Returned',
                   np.where(df['PaymentStatus'] == 'Failed', 'Unpaid',
                   np.where((df['Status'] == 'Completed') & (df['PaymentStatus'] == 'Paid'), 'Valid',
                            'Other'))))

# MonthYear column — initialize as np.nan (float64) so Spark can infer StringType
mask = df['Year'].notna()
df['MonthYear'] = np.nan
df.loc[mask, 'MonthYear'] = df.loc[mask, 'Month'].astype(str) + ' ' + df.loc[mask, 'Year'].astype(int).astype(str)

# Reorder columns
col_order = ['OrderID', 'OrderDate', 'CustomerID', 'CustomerSegment', 'Age', 'AgeBucket', 'City',
             'ProductID', 'ProductName', 'Category', 'UnitPrice',
             'Quantity', 'Discount', 'Revenue',
             'PaymentMethod', 'Status', 'DayName', 'Month', 'Year', 'MonthYear',
             'PaymentID', 'PaymentDate', 'PaymentStatus',
             'SignupDate', 'OrderType']
col_order = [c for c in col_order if c in df.columns]
df = df[col_order]

print(f"df built: {df.shape[0]} rows, {df.shape[1]} columns")
print(f"MonthYear in df: {'MonthYear' in df.columns}")

# --- Save to Unity Catalog table ---
spark_df = spark.createDataFrame(df)
spark_df.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("shop_perfomance.default.joined_shop_data")

print(f"Saved {df.shape[0]} rows, {df.shape[1]} columns to shop_perfomance.default.joined_shop_data")

# --- Verify by reading back ---
verification = spark.table("shop_perfomance.default.joined_shop_data")
print(f"Verification: {verification.count()} rows")
print(f"All columns ({len(verification.columns)}): {verification.columns}")

# Show all 25 columns including MonthYear
display(verification.select(
    "OrderID", "CustomerID", "OrderDate", "ProductID", "Quantity", "Discount",
    "PaymentMethod", "Status", "DayName", "Month", "Year", "MonthYear",
    "ProductName", "Category", "UnitPrice", "Revenue",
    "Age", "City", "SignupDate", "CustomerSegment", "AgeBucket",
    "PaymentID", "PaymentDate", "PaymentStatus",
    "OrderType"
))

# COMMAND ----------

# DBTITLE 1,Display full joined table
# Display the full joined table (all rows)
full_table = spark.table("shop_perfomance.default.joined_shop_data")
print(f"Rows: {full_table.count()}, Columns: {len(full_table.columns)}")
display(full_table)

# COMMAND ----------

# DBTITLE 1,Null check on joined df
# Comprehensive null check on the joined df (self-contained)
import pandas as pd
import numpy as np

# --- Load all 4 raw tables fresh from Spark ---
orders = spark.table('shop_perfomance.default.orders').toPandas()
products = spark.table('shop_perfomance.default.products').toPandas()
customers = spark.table('shop_perfomance.default.customers').toPandas()
payments = spark.table('shop_perfomance.default.payments').toPandas()

# --- Clean orders ---
orders = orders.drop_duplicates().reset_index(drop=True)
orders['OrderDate'] = pd.to_datetime(orders['OrderDate'], errors='coerce')
orders['Quantity'] = orders['Quantity'].clip(lower=1).fillna(orders['Quantity'].median())
orders['Discount'] = orders['Discount'].fillna(0)
orders['PaymentMethod'] = orders['PaymentMethod'].fillna('Unknown')

# --- Clean customers ---
customers['Age'] = customers['Age'].fillna(customers['Age'].median()).astype(int)
customers['AgeBucket'] = np.where(customers['Age'] <= 25, 'Youth',
                          np.where(customers['Age'] <= 35, 'Young Adults',
                          np.where(customers['Age'] <= 45, 'Adults',
                          np.where(customers['Age'] <= 55, 'Middle-Aged',
                                   'Pensioners'))))
customers['City'] = customers['City'].str.strip().str.title()
customers['City'] = customers['City'].replace({'Mashad': 'Mashhad'})
customers['City'] = customers['City'].fillna('Uncategorized')
customers['SignupDate'] = pd.to_datetime(customers['SignupDate'])

# --- Clean payments ---
payments['PaymentDate'] = pd.to_datetime(payments['PaymentDate'], errors='coerce')

# --- Full join ---
df = orders.merge(products, on='ProductID', how='left')
df = df.merge(customers, on='CustomerID', how='left')
# Drop the 30 rows with CustomerID 999999 (placeholder ID with no customer profile)
df = df[df['CustomerID'] != 999999].reset_index(drop=True)
df = df.merge(payments, on='OrderID', how='left')

# --- Derived columns ---
df['Revenue'] = (df['Quantity'] * df['UnitPrice'] * (1 - df['Discount'])).round().astype(int)
df['Quantity'] = df['Quantity'].astype(int)
df['UnitPrice'] = df['UnitPrice'].astype(int)
df['Age'] = df['Age'].fillna(df['Age'].median()).astype(int)  # fill unmatched with median
df['PaymentID'] = df['PaymentID'].astype('Int64')
df['OrderType'] = np.where(df['Status'] == 'Cancelled', 'Cancelled',
                   np.where(df['Status'] == 'Returned', 'Returned',
                   np.where(df['PaymentStatus'] == 'Failed', 'Unpaid',
                   np.where((df['Status'] == 'Completed') & (df['PaymentStatus'] == 'Paid'), 'Valid',
                            'Other'))))

# --- Null check ---
print("=" * 70)
print(f"JOINED df  ({df.shape[0]:,} rows, {df.shape[1]} columns)")
print("=" * 70)

total_nulls = df.isnull().sum().sum()
null_cols = df.isnull().sum()
null_cols = null_cols[null_cols > 0].sort_values(ascending=False)

print(f"\nTotal nulls: {total_nulls}")
print(f"Columns with nulls: {len(null_cols)} / {df.shape[1]}")

if len(null_cols) == 0:
    print("\nNo nulls found ✅")
else:
    source_map = {}
    for col in ['OrderID','CustomerID','OrderDate','ProductID','Quantity','Discount','PaymentMethod','Status','DayName','Month','Year']:
        source_map[col] = 'orders'
    for col in ['ProductName','Category','UnitPrice']:
        source_map[col] = 'products'
    for col in ['Age','AgeBucket','City','SignupDate','CustomerSegment']:
        source_map[col] = 'customers'
    for col in ['PaymentID','PaymentDate','PaymentStatus']:
        source_map[col] = 'payments'
    for col in ['Revenue','OrderType']:
        source_map[col] = 'derived'
    
    print(f"\n{'Column':25s} {'Nulls':>8s} {'% of rows':>10s}  Source")
    print("-" * 70)
    by_source = {}
    for col, count in null_cols.items():
        pct = (count / len(df)) * 100
        src = source_map.get(col, '?')
        by_source[src] = by_source.get(src, 0) + count
        print(f"  {col:25s} {count:>8,} {pct:>9.2f}%  {src}")
        null_rows = df[df[col].isnull()].head(3)
        for idx, row in null_rows.iterrows():
            print(f"    Row {idx}: OrderID={row['OrderID']}, Status={row['Status']}, PaymentStatus={row.get('PaymentStatus', 'N/A')}")
    
    print(f"\n{'=' * 70}")
    print("NULLS BY SOURCE TABLE")
    print("=" * 70)
    for src, count in sorted(by_source.items(), key=lambda x: -x[1]):
        print(f"  {src:15s}: {count:>6,} nulls")

display(df.head(5))

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,AOV and order breakdown: valid, cancelled, returned, unpaid
# Revenue analysis: valid vs cancelled, returned, unpaid orders
# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()
joined['OrderDate'] = pd.to_datetime(joined['OrderDate'])

# --- Split orders into categories ---
# Valid orders: only Completed + Paid (exclude cancelled, returned, unpaid)
valid_orders = joined[
    (joined['Status'] == 'Completed') &
    (joined['PaymentStatus'] == 'Paid')
]

# Cancelled orders
cancelled_orders = joined[joined['Status'] == 'Cancelled']

# Returned orders
returned_orders = joined[joined['Status'] == 'Returned']

# Unpaid orders (payment failed)
unpaid_orders = joined[joined['PaymentStatus'] == 'Failed']

# --- Average Order Value (valid orders only) ---
total_revenue = valid_orders['Revenue'].sum()
total_valid_orders = len(valid_orders)
aov = total_revenue / total_valid_orders

print("=" * 50)
print("AVERAGE ORDER VALUE (Valid Orders Only)")
print("=" * 50)
print(f"Total valid revenue:  {total_revenue:,}")
print(f"Total valid orders:  {total_valid_orders:,}")
print(f"Average Order Value:  {aov:,.2f}")

# --- Order breakdown ---
print(f"\n{'=' * 50}")
print("ORDER BREAKDOWN")
print("=" * 50)
print(f"Total orders:           {len(joined):,}  | Revenue: {joined['Revenue'].sum():,}")
print(f"Valid (completed+paid): {total_valid_orders:,}  | Revenue: {total_revenue:,}")
print(f"Cancelled:              {len(cancelled_orders):,}  | Revenue: {cancelled_orders['Revenue'].sum():,}")
print(f"Returned:               {len(returned_orders):,}  | Revenue: {returned_orders['Revenue'].sum():,}")
print(f"Unpaid (failed):        {len(unpaid_orders):,}  | Revenue: {unpaid_orders['Revenue'].sum():,}")

# --- AOV by Category ---
print(f"\n{'=' * 50}")
print("AOV BY CATEGORY (Valid Orders)")
print("=" * 50)
cat_aov = valid_orders.groupby('Category').agg(
    total_revenue=('Revenue', 'sum'),
    order_count=('Revenue', 'count'),
).reset_index()
cat_aov['avg_order_value'] = (cat_aov['total_revenue'] / cat_aov['order_count']).round(2)
cat_aov = cat_aov.sort_values('total_revenue', ascending=False)
print(cat_aov.to_string(index=False))

# --- AOV by AgeBucket ---
print(f"\n{'=' * 50}")
print("AOV BY AGEBUCKET (Valid Orders)")
print("=" * 50)
age_aov = valid_orders.groupby('AgeBucket').agg(
    total_revenue=('Revenue', 'sum'),
    order_count=('Revenue', 'count'),
).reset_index()
age_aov['avg_order_value'] = (age_aov['total_revenue'] / age_aov['order_count']).round(2)
age_aov = age_aov.sort_values('total_revenue', ascending=False)
print(age_aov.to_string(index=False))

# --- Show samples ---
print(f"\n{'=' * 50}")
print("SAMPLE VALID ORDERS")
print("=" * 50)
display(valid_orders[['OrderID', 'OrderDate', 'CustomerID', 'AgeBucket', 'ProductName', 'Category', 'Revenue', 'Status', 'PaymentStatus']].head(20))

# COMMAND ----------

# Load a table from Unity Catalog into pandas, then visualize with matplotlib
import pandas as pd
import matplotlib.pyplot as plt

# 1. Load the table from Spark into a pandas DataFrame
df = spark.table("shop_perfomance.default.joined_shop_data").toPandas()

# 2. (Optional) Convert date columns if needed
df['OrderDate'] = pd.to_datetime(df['OrderDate'])

# 3. Aggregate — e.g. total revenue by category (valid orders only)
valid = df[(df['Status'] == 'Completed') & (df['PaymentStatus'] == 'Paid')]
rev_by_cat = valid.groupby('Category')['Revenue'].sum().sort_values(ascending=False)

# 4. Plot
fig, ax = plt.subplots(figsize=(10, 6))
ax.bar(rev_by_cat.index, rev_by_cat.values, color='steelblue')
ax.set_xlabel('Category')
ax.set_ylabel('Total Revenue')
ax.set_title('Total Revenue by Category (Valid Orders)')
plt.xticks(rotation=45, ha='right')
plt.tight_layout()
plt.show()

# --- Revenue over time (monthly) ---
monthly_rev = valid.set_index('OrderDate').resample('ME')['Revenue'].sum()

fig2, ax2 = plt.subplots(figsize=(12, 5))
ax2.plot(monthly_rev.index, monthly_rev.values, marker='o', color='teal')
ax2.set_xlabel('Month')
ax2.set_ylabel('Revenue')
ax2.set_title('Monthly Revenue Trend (Valid Orders)')
plt.tight_layout()
plt.show()

print("""
Pattern:
  1. spark.table('catalog.schema.table_name').toPandas()  → loads into pandas
  2. Aggregate / filter with pandas as needed
  3. Plot with plt.bar(), plt.plot(), plt.scatter(), etc.
  4. plt.show() to render inline in the notebook
""")

# COMMAND ----------

# KPI: Total Revenue (Valid Orders)
import pandas as pd
import matplotlib.pyplot as plt

# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()
joined['OrderDate'] = pd.to_datetime(joined['OrderDate'])

# Filter to valid orders only (Completed + Paid)
valid = joined[
    (joined['Status'] == 'Completed') &
    (joined['PaymentStatus'] == 'Paid')
]

total_revenue = valid['Revenue'].sum()
valid_order_count = len(valid)
aov = total_revenue / valid_order_count if valid_order_count > 0 else 0

# --- Display KPI as a styled figure ---
fig, axes = plt.subplots(1, 3, figsize=(14, 3))
fig.suptitle('Revenue KPIs (Valid Orders Only)', fontsize=16, fontweight='bold', y=1.05)

kpis = [
    ('Total Revenue', f'{total_revenue:,}', 'steelblue'),
    ('Valid Orders', f'{valid_order_count:,}', 'teal'),
    ('Avg Order Value', f'{aov:,.2f}', 'coral'),
]

for ax, (title, value, color) in zip(axes, kpis):
    ax.axis('off')
    ax.add_patch(plt.Rectangle((0, 0), 1, 1, color=color, alpha=0.15, transform=ax.transAxes))
    ax.text(0.5, 0.60, title, ha='center', va='center', fontsize=13, color='gray', transform=ax.transAxes)
    ax.text(0.5, 0.30, value, ha='center', va='center', fontsize=24, fontweight='bold', color=color, transform=ax.transAxes)

plt.tight_layout()
plt.show()

# --- Print summary ---
print(f"Total Revenue (Valid Orders): {total_revenue:,}")
print(f"Valid Order Count:           {valid_order_count:,}")
print(f"Average Order Value:          {aov:,.2f}")
print(f"Total Orders (all):          {len(joined):,}")
print(f"Valid % of Total Orders:     {(valid_order_count / len(joined) * 100):.1f}%")

# COMMAND ----------



# COMMAND ----------

# Revenue by City (Valid Orders) — bar chart
import pandas as pd
import matplotlib.pyplot as plt

# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()
joined['OrderDate'] = pd.to_datetime(joined['OrderDate'])

# Filter to valid orders only (Completed + Paid)
valid = joined[
    (joined['Status'] == 'Completed') &
    (joined['PaymentStatus'] == 'Paid')
]

# Aggregate total revenue by City
rev_by_city = (
    valid.groupby('City')['Revenue']
    .sum()
    .sort_values(ascending=False)
)

# Plot
fig, ax = plt.subplots(figsize=(12, 6))
ax.bar(rev_by_city.index, rev_by_city.values, color='steelblue')
ax.set_xlabel('City')
ax.set_ylabel('Total Revenue')
ax.set_title('Total Revenue by City (Valid Orders)')
plt.xticks(rotation=45, ha='right')
plt.tight_layout()
plt.show()

# Print the numbers
print(rev_by_city.to_string())

# COMMAND ----------

# Charts: Top 10 Products by Revenue and Units Sold (Valid Orders)
import pandas as pd
import matplotlib.pyplot as plt

# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()
joined['OrderDate'] = pd.to_datetime(joined['OrderDate'])

# Filter to valid orders only (Completed + Paid)
valid = joined[
    (joined['Status'] == 'Completed') &
    (joined['PaymentStatus'] == 'Paid')
]

# --- Aggregate by ProductName (top 10 only) ---
prod_rev = valid.groupby('ProductName')['Revenue'].sum().sort_values(ascending=False).head(10)
prod_qty = valid.groupby('ProductName')['Quantity'].sum().sort_values(ascending=False).head(10)

# --- Chart 1: Top 10 Products by Revenue ---
fig, ax = plt.subplots(figsize=(10, 6))
ax.barh(prod_rev.index[::-1], prod_rev.values[::-1], color='steelblue')
ax.set_xlabel('Total Revenue')
ax.set_ylabel('Product')
ax.set_title('Top 10 Products by Revenue (Valid Orders)')
plt.tight_layout()
plt.show()

# --- Chart 2: Top 10 Products by Units Sold ---
fig2, ax2 = plt.subplots(figsize=(10, 6))
ax2.barh(prod_qty.index[::-1], prod_qty.values[::-1], color='teal')
ax2.set_xlabel('Total Units Sold')
ax2.set_ylabel('Product')
ax2.set_title('Top 10 Products by Units Sold (Valid Orders)')
plt.tight_layout()
plt.show()

# Print the numbers
print("Top 10 Products by Revenue:")
print(prod_rev.to_string())
print(f"\nTop 10 Products by Units Sold:")
print(prod_qty.to_string())

# COMMAND ----------



# COMMAND ----------

# Revenue by Customer Segment (Valid Orders) — bar chart
import pandas as pd
import matplotlib.pyplot as plt

# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()
joined['OrderDate'] = pd.to_datetime(joined['OrderDate'])

# Filter to valid orders only (Completed + Paid)
valid = joined[
    (joined['Status'] == 'Completed') &
    (joined['PaymentStatus'] == 'Paid') &
    (joined['CustomerSegment'] != 'Unknown')
]

# Aggregate total revenue by CustomerSegment
rev_by_segment = (
    valid.groupby('CustomerSegment')['Revenue']
    .sum()
    .sort_values(ascending=False)
)

# Plot
fig, ax = plt.subplots(figsize=(10, 6))
ax.bar(rev_by_segment.index, rev_by_segment.values, color='steelblue')
ax.set_xlabel('Customer Segment')
ax.set_ylabel('Total Revenue')
ax.set_title('Total Revenue by Customer Segment (Valid Orders)')
plt.xticks(rotation=45, ha='right')
plt.tight_layout()
plt.show()

# Print the numbers
print(rev_by_segment.to_string())

# COMMAND ----------

# Chart: Orders by Status (% of Total)
import pandas as pd
import matplotlib.pyplot as plt

# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()
joined['OrderDate'] = pd.to_datetime(joined['OrderDate'])

# --- Count orders by Status, convert to percentages ---
count_by_status = joined['Status'].value_counts()
pct_by_status = (count_by_status / len(joined) * 100).sort_values(ascending=True)

fig, ax = plt.subplots(figsize=(10, 6))
bars = ax.barh(pct_by_status.index, pct_by_status.values, color='steelblue', edgecolor='black')
ax.set_xlabel('% of Orders')
ax.set_ylabel('Status')
ax.set_title('Orders by Status (%)', fontsize=14, fontweight='bold')

# Add value labels on bars
for bar, v in zip(bars, pct_by_status.values):
    ax.text(v + max(pct_by_status.values) * 0.01, bar.get_y() + bar.get_height() / 2,
            f'{v:.1f}%', ha='left', va='center', fontweight='bold')

plt.tight_layout()
plt.show()

# Print summary
print("=" * 40)
print("ORDER % BY STATUS")
print("=" * 40)
print(pct_by_status.sort_values(ascending=False).round(2).to_string())
print(f"\nTotal orders: {len(joined):,}")

# COMMAND ----------

# Chart: Which Payment Method Fails the Most
import pandas as pd
import matplotlib.pyplot as plt

# Load the joined dataset
joined = spark.table("shop_perfomance.default.joined_shop_data").toPandas()

# Exclude 'Unknown' payment method
joined = joined[joined['PaymentMethod'] != 'Unknown']

# Count failed payments by PaymentMethod
failed = joined[joined['PaymentStatus'] == 'Failed']
failed_by_method = failed['PaymentMethod'].value_counts().sort_values(ascending=True)

# Also get total orders per method for context (failure rate)
total_by_method = joined['PaymentMethod'].value_counts()
fail_rate = (failed_by_method.reindex(total_by_method.index, fill_value=0) / total_by_method * 100).round(2)

# Plot
fig, ax = plt.subplots(figsize=(10, 6))
bars = ax.barh(failed_by_method.index, failed_by_method.values, color='crimson', edgecolor='black')
ax.set_xlabel('Number of Failed Payments')
ax.set_ylabel('Payment Method')
ax.set_title('Failed Payments by Payment Method', fontsize=14, fontweight='bold')

# Add value labels on bars
for bar, v in zip(bars, failed_by_method.values):
    ax.text(v + max(failed_by_method.values) * 0.01, bar.get_y() + bar.get_height() / 2,
            f'{v:,}', ha='left', va='center', fontweight='bold')

plt.tight_layout()
plt.show()

# Print summary
print("=" * 55)
print("FAILED PAYMENTS BY PAYMENT METHOD")
print("=" * 55)
print(f"{'Method':20s} {'Failures':>10s} {'Total':>10s} {'Fail %':>8s}");
print("-" * 55)
for method in fail_rate.sort_values(ascending=False).index:
    fails = failed_by_method.get(method, 0)
    total = total_by_method[method]
    rate = fail_rate[method]
    print(f"{method:20s} {fails:>10,} {total:>10,} {rate:>7.2f}%")
print(f"\nTotal failed payments: {len(failed):,}")

# COMMAND ----------

# Analyze: Do bigger discounts lead to lower revenue?


import pandas as pd
import plotly.graph_objects as go

TABLE_NAME = "shop_perfomance.default.joined_shop_data"
DISCOUNT_COL = "Discount"      # e.g. 0.10 = 10% off
REVENUE_COL  = "Revenue"       # net revenue after discount

df = spark.table(TABLE_NAME).toPandas()

# Bin discounts into buckets for easier comparison
df['discount_bucket'] = pd.cut(
    df[DISCOUNT_COL],
    bins=[-0.001, 0, 0.05, 0.10, 0.20, 0.30, 1.001],
    labels=['0% (none)', '0-5%', '5-10%', '10-20%', '20-30%', '30%+']
)

agg = df.groupby('discount_bucket', observed=True).agg(
    avg_revenue=(REVENUE_COL, 'mean'),
    total_revenue=(REVENUE_COL, 'sum'),
    num_orders=(REVENUE_COL, 'count'),
).reset_index()

fig = go.Figure()

fig.add_trace(
    go.Bar(x=agg['discount_bucket'], y=agg['avg_revenue'],
           name='Avg Revenue/Order', marker_color='coral',
           text=agg['avg_revenue'].round(1), textposition='outside'),
)

fig.update_layout(
    title='Average Revenue per Order by Discount Level',
    height=400,
    showlegend=False,
)
fig.update_yaxes(title_text='Avg Revenue / Order')
fig.update_xaxes(title_text='Discount Level')

fig.show()

display(agg)

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

