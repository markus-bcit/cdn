## CDN Project

An experimental edge CDN caching proxy for HLS video streaming, paired with a Star Schema data warehouse that ingests delivery logs to power descriptive analytics to cover COMP 7171 and 8071 term projects.

The goal of this project was to explore the technology and systems behind CDN systems, and to cover the term projects for COMP 7171 and 8071.

The project consist of two main potions, the CDN and data warehouse. The small CDN has a little dashboard to represent the two caching methods, LRU and video-aware.
![](./2026-12-03-13-30-38.png)

The database portion uses DuckDB for analytics for OLAP queries. Logs are processed from the CDN into the DB which is represented on a separate dashboard. 

![](./2026-12-03-13-31-12.png)
