# Shop_Performance-


# 🛍️ Shop Performance Analysis | E-commerce Data Analytics

## 📌 Project Overview

This project investigates the business performance of an online retail shop selling electronics, accessories, wearables, home office products, stationery and gaming products.

The analysis covers the period **January 2024 to June 2026** and aims to transform four raw datasets into meaningful business insights.

The Head of Operations needs a clear understanding of the shop's financial performance, customer purchasing behaviour, product performance and payment reliability.

As a Data Analyst, my objective is to clean, analyse and combine the available datasets to identify business trends, uncover performance gaps and provide actionable recommendations.

The project demonstrates how data analytics can support business decision-making by transforming raw data into reliable information.

---

## 🎯 Business Objectives

The analysis aims to answer the following business questions:

1. **Revenue Performance:** How much revenue did the shop generate, how many orders were placed, and what was the average order value?

2. **Sales Trends:** Is revenue growing, declining or remaining stable? Are there seasonal sales patterns?

3. **Product Performance:** Which products and categories generate the highest revenue and which sell the most units?

4. **Customer Analysis:** Which cities and customer segments (New, Regular and VIP) contribute the most business value?

5. **Order and Payment Performance:** What percentage of orders are cancelled or returned? How frequently do payments fail, and which payment methods experience the highest failure rates?

6. **Discount Analysis:** Do larger discounts encourage bigger purchases, or do they reduce revenue?

---

## 📂 Dataset Overview

The project uses four interconnected datasets:

| Dataset | Description | Approximate Records |
|---|---|---:|
| customers.csv | Customer demographics, location and segmentation | 10,000 |
| orders.csv | Order transactions, quantities, discounts and payment methods | 50,000 |
| payments.csv | Payment attempts and payment statuses | Not specified |
| products.csv | Product information, categories and prices | 20 products |

### Dataset Relationships

The datasets are connected through the following keys:

- `CustomerID`: Connects orders to customers.
- `ProductID`: Connects orders to products.
- `OrderID`: Connects orders to payment attempts.

The orders dataset contains one row per order line, while the payments dataset contains one row per payment attempt. Join operations must account for these different levels of detail to avoid double-counting revenue.

---

## 🛠️ Tools & Technologies

The project uses the following analytical technologies:

| Tool | Application |
|---|---|
| SQL | Data exploration, cleaning, joins and aggregation |
| Python | Data analysis and statistical investigation |
| Pandas | Data manipulation and transformation |
| Power BI | Interactive dashboards and data visualisation |
| Excel | Data inspection and validation |

---

## 🧹 Data Cleaning & Preparation

Data cleaning is an important stage of this project because the raw datasets may contain inconsistencies and quality issues.

The following checks are included:

- **Missing Values:** Identify null and blank values and determine appropriate handling methods.
- **Duplicate Records:** Investigate duplicate orders and repeated records.
- **Invalid Values:** Check unusual quantities, discounts and product prices.
- **Inconsistent Text:** Identify inconsistent city names and text formatting.
- **Referential Integrity:** Verify that order records link to valid customers and products.
- **Data Types:** Validate date, numerical and categorical columns.
- **Order Status:** Investigate cancelled and returned orders.
- **Payment Status:** Identify successful and failed payment attempts.

All cleaning decisions are documented to maintain transparency and analytical accuracy.

---

## 🔗 Data Integration & Transformation

The datasets are combined to create a unified analytical dataset.

The main relationships include:

- Orders joined with Customers to analyse customer locations and segments.
- Orders joined with Products to analyse product categories and prices.
- Orders joined with Payments to investigate payment performance.

### Feature Engineering

New analytical fields are created to support the investigation.

**1. Revenue Calculation**

Revenue per order line:

Revenue = Quantity × UnitPrice × (1 - Discount)

The treatment of cancelled, returned and unpaid orders is explicitly defined before calculating recognised revenue.

**2. Time-Based Features**

Extract:
- Year
- Month
- Monthly sales period

These fields support time-series analysis and seasonal comparisons.

**3. Customer Segmentation**

Analyse performance across:
- New customers
- Regular customers
- VIP customers

---

## 📊 Exploratory Data Analysis (EDA)

The project investigates several dimensions of business performance.

### 1. Revenue Analysis
- Total revenue.
- Revenue trends over time.
- Average order value.
- Monthly revenue growth.
- Seasonal sales patterns.

### 2. Product Analysis
- Top-performing products.
- Revenue by product category.
- Units sold by product.
- Product revenue versus sales volume.

### 3. Customer Analysis
- Revenue by customer segment.
- Customer distribution by city.
- Purchasing behaviour.
- Customer contribution to total revenue.

### 4. Order Analysis
- Total number of orders.
- Cancelled orders.
- Returned orders.
- Order status distribution.

### 5. Payment Analysis
- Successful payment rate.
- Failed payment rate.
- Payment performance by payment method.

### 6. Discount Analysis
- Relationship between discount levels and order value.
- Discount impact on revenue.
- Comparison of purchasing behaviour across discount levels.

---

## 📈 Dashboard & Visualisation

The final deliverable is a business dashboard or a presentation containing 5–8 slides.

The visualisations are designed to communicate business performance to the Head of Operations.

Planned dashboard components include:

| Visualisation | Business Purpose |
|---|---|
| KPI Cards | Revenue, orders and average order value |
| Line Chart | Monthly revenue trends |
| Bar Chart | Top-performing products and categories |
| Bar Chart | Revenue by customer city |
| Customer Segmentation | Performance by customer segment |
| Payment Analysis | Successful versus failed payments |
| Discount Analysis | Discount levels and revenue performance |

The dashboard focuses on simplicity, clarity and actionable business insights.

---

## 💡 Business Recommendations

The final analysis will conclude with three evidence-based recommendations.

These recommendations will focus on:

1. Revenue improvement and sales growth opportunities.
2. Product and customer segment performance.
3. Payment efficiency, discount management and operational improvements.

Each recommendation will be supported by analytical findings and measurable business outcomes.

---

## 📁 Project Structure

```text
Shop-Performance-Analysis/
│
├── data/
│   ├── customers.csv
│   ├── orders.csv
│   ├── payments.csv
│   └── products.csv
│
├── sql/
│   ├── 01_data_exploration.sql
│   ├── 02_data_cleaning.sql
│   ├── 03_data_integration.sql
│   └── 04_business_analysis.sql
│
├── notebooks/
│   └── shop_performance_analysis.ipynb
│
├── dashboard/
│   └── shop_performance_dashboard.pbix
│
├── reports/
│   └── business_analysis_report.pdf
│
├── README.md
└── requirements.txt
```

*This is the proposed project structure; files will be added as the project develops.*

---

## 🚀 Project Progress

- [ ] Data exploration and profiling.
- [ ] Data quality assessment.
- [ ] Data cleaning and preparation.
- [ ] SQL joins and data integration.
- [ ] Feature engineering.
- [ ] Exploratory data analysis.
- [ ] Business question investigation.
- [ ] Dashboard development.
- [ ] Business recommendations.
- [ ] Final project documentation.

---

## 👩‍💻 Author

**Nomvano Princess Malatha**


