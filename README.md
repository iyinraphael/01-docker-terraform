# Answers 

## Solution 3

```SQL
SELECT COUNT(trip_distance)
FROM yellow_taxi_data_2025
WHERE EXTRACT(MONTH FROM pickup_datetime) = '11'
	AND trip_distance <= 1.0;
```

## Solution 4

```SQL
SELECT pickup_datetime, trip_distance
FROM yellow_taxi_data_2025
WHERE trip_distance < 100.0
ORDER BY trip_distance DESC;
```

## Solution 5

```SQL
SELECT pickup_zone, location_sum.total_money
FROM taxi_zone,
	(SELECT pickup_location_id, SUM(total_amount) as total_money
	 FROM yellow_taxi_data_2025
	 WHERE pickup_datetime 
	 	BETWEEN '2025-11-18 00:00:00'
	 	AND '2025-11-18 24:00:00'
     GROUP BY pickup_location_id) AS location_sum
WHERE location_sum.pickup_location_id = taxi_zone.location_id
ORDER BY location_sum.total_money DESC;
```

## Question 6 Solution

```SQL
SELECT tip_amount, 
	(SELECT pickup_zone
	 FROM taxi_zone
	 WHERE yellow_taxi_data_2025.dropoff_location_id = taxi_zone.location_id)
FROM yellow_taxi_data_2025
WHERE pickup_datetime 
	BETWEEN '2025-11-01 00:00:00' AND '2025-11-30 24:00:00'
	AND pickup_location_id IN 
		(SELECT location_id
	 	FROM taxi_zone
	 	WHERE pickup_zone = 'East Harlem North')
ORDER BY tip_amount DESC;
```
