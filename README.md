# NYC Taxi Dataset Analysis using PySpark

## Project Overview
This project performs data analysis on the **NYC Yellow Taxi Trip Dataset** using **PySpark**.  
It demonstrates big data processing concepts such as feature engineering, aggregations, and window functions on a real-world dataset.

The analysis focuses on revenue calculation, passenger trends, vendor performance, payment patterns, and route popularity.

---

## Technologies Used
- Python  
- PySpark  
- Apache Spark  
- Parquet  
- VS Code  

---

## Dataset Information
- Dataset: NYC Yellow Taxi Trip Records  
- Month: January 2020  
- Source: NYC Taxi & Limousine Commission (TLC)

The dataset is **not included** in this repository due to its size.

## Analysis Performed

1. **Revenue Calculation**  
   - Created a `Revenue` column using fare, taxes, tips, tolls, and surcharges.

2. **Passenger Distribution by Pickup Location**  
   - Identified pickup locations with the highest passenger counts.

3. **Vendor Performance Analysis**  
   - Calculated average fare and average revenue per vendor.

4. **Daily Payment Analysis**  
   - Counted daily transactions grouped by payment type.

5. **Top Vendors on a Specific Date**  
   - Identified the top 2 vendors by total revenue on a selected date.

6. **Most Popular Route**  
   - Found the pickup–dropoff route with the highest passenger count.

7. **Recent Pickup Activity**  
   - Simulated near real-time analysis using the latest 10 trips.
