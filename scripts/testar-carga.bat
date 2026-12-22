@echo off
REM Ajustar os argumentos do ensaio conforme necessario.
mvn exec:java -Dexec.mainClass=uminho.sd.Carga -Dexec.args="localhost:50051 CantinaTeste 2027-01-05 almoco 10 50 2000 450"
