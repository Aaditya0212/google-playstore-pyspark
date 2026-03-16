# Google Play Store Analysis — PySpark

Large-scale analysis of 10,000+ Google Play Store apps using PySpark and Spark SQL. Processes over 1 million data points to uncover install trends, rating patterns, and monetization insights across app categories.

**Dataset:** [Google Play Store Apps — Kaggle](https://www.kaggle.com/datasets/lava18/google-play-store-apps)  
**Tools:** PySpark, Spark SQL, Pandas, Matplotlib, Seaborn  
**Environment:** Google Colab / Local PySpark

---

## What This Project Does

| Step | Description |
|---|---|
| Data ingestion | Loads 10K+ rows CSV into a Spark DataFrame |
| Cleaning | Casts types, strips symbols from Installs/Price, drops nulls |
| Spark SQL | Registers temp view and runs analytical queries |
| Visualization | Exports bar charts and pie charts to `/output/` |

---

## Analyses Included

1. **Top 10 apps by review count** — identifies most-engaged apps
2. **Top 10 apps by total installs** — free vs paid breakdown
3. **Top 10 paid apps by installs** — best-performing paid apps
4. **Top paid apps with rating > 4.5** — high quality + revenue signal
5. **Category-level summary** — avg rating, app count, total installs per category

---

## Sample Findings

- **Game** and **Communication** categories dominate total install volume
- Paid apps with rating > 4.5 are heavily concentrated in **Tools** and **Productivity**
- WhatsApp, Facebook, and Google Drive lead review counts by a large margin
- ~8% of records had null or invalid values — handled in the cleaning step

---

## How to Run

**Option 1 — Google Colab (easiest)**
1. Upload `googleplaystore.csv` to your Colab session
2. Open `playstore_analysis.ipynb` in Colab
3. Run all cells

**Option 2 — Local**
```bash
pip install pyspark pandas matplotlib seaborn
mkdir output
python playstore_analysis.py
```

---

## Project Structure

```
google-playstore-pyspark/
├── playstore_analysis.py      # Main PySpark script
├── playstore_analysis.ipynb   # Notebook version (Colab-ready)
├── output/                    # Generated charts (gitignored)
│   ├── top10_reviews.png
│   ├── top10_installs.png
│   └── top_paid_high_rated.png
├── .gitignore
└── README.md
```

---

## Skills Demonstrated

- PySpark DataFrame operations (cast, regexp_replace, dropna)
- Spark SQL for aggregations, filtering, and ranking
- Converting Spark DataFrames to Pandas for visualization
- Data cleaning at scale (type normalization, null handling)
- Matplotlib and Seaborn for analytical charting

---

## About

**Author:** Aaditya Patel | [LinkedIn](https://linkedin.com/in/aaditya0212) | [GitHub](https://github.com/Aaditya0212)  
Part of a data engineering and analytics portfolio.
