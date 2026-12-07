# Near-Duplicate-News-Detector
Real-Time Near-Duplicate News Detector using Spark and MinHash LS  


## To run kafka and zookeper 
run Docker Desktop , write this code in terminal
> docker compose up -d

### How to test
Run this command in a new terminal to see the messages arriving from the producer:
> docker exec -it kafka kafka-console-consumer --topic news-stream --bootstrap-server localhost:9092

