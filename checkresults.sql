SELECT * FROM YOUR_SCHEMA.maria_medal_results 
ORDER BY created_at DESC
;


SELECT medal, COUNT(*) 
FROM olympic_dataset.athlete_event_results 
GROUP BY medal
;