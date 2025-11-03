# Global Water Consumption Analysis

This project analyzes global water consumption patterns using Apache Spark. The analysis looks at how different countries use water across agricultural, industrial, and domestic sectors, and explores trends over time.

## What's Inside

The project uses PySpark to process water consumption data and generate insights about:

- Which countries have the most stable water usage patterns
- Water consumption trends in arid regions (low rainfall areas)
- Sudden spikes in water consumption and what might cause them
- Differences between developed and developing nations
- Whether water conservation policies actually make a difference (looking at changes before and after 2010)

## Project Structure

```
spark/
├── data/
│   └── cleaned_global_water_consumption.csv
├── water_consumption_analysis.py
└── README.md
```

## Getting Started

### What You Need

- Python 3.7+
- Apache Spark 3.x
- PySpark
- pandas
- matplotlib

### Installing Dependencies

```bash
pip install pyspark pandas matplotlib
```

### Running the Analysis

1. Make sure your data file is in the `data/` folder
2. Update the file path in `water_consumption_analysis.py` if needed (line 13)
3. Run the script:

```bash
spark-submit water_consumption_analysis.py
```

Or if you're just using Python:

```bash
python water_consumption_analysis.py
```

## The Data

The dataset includes information about:

- Country and year
- Total water consumption
- Water use by sector (agriculture, industry, domestic)
- Precipitation levels
- Groundwater availability

## What The Analysis Does

### RDD Operations

The script starts by loading the CSV as an RDD and cleaning it up—filtering out bad data and values that don't make sense.

### SQL Queries

After converting to a DataFrame, several SQL queries run to find:

- Countries with consistent water usage (low standard deviation)
- How arid regions manage their water
- Year-over-year consumption spikes
- Developed vs developing country patterns
- Pre/post-2010 changes (to see if conservation efforts worked)

### Visualizations

Three charts get generated:

1. Stacked bar chart showing water use by sector and country type
2. Scatter plot of consumption stability across countries
3. Line graph tracking regional trends over time

## Notes

- The script filters out outliers (negative values or unrealistically high consumption)
- You can modify the list of "developed countries" on line 101 to match your dataset
- The 2010 cutoff for policy analysis is arbitrary—feel free to change it based on what you're studying

## Future Ideas

- Add more regions to the analysis
- Include population data to calculate per-capita usage
- Look at seasonal patterns if monthly data becomes available
- Predict future consumption using time series models
