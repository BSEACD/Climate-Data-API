# Climate-Data-API
A Python-based API was developed to streamline the process of downloading, processing, and analyzing PRISM Climate Group datasets. This tool is particularly useful for handling and processing large, complex, spatiotemporal datasets, as the interface allows users to request specific data from a server without needing to understand or engage with the underlying computational complexity of the server's internal systems. 

The PRISM Climate Group gathers and centralizes climate measurements from various monitoring networks and integrates them into high-resolution, gridded raster datasets. Downloaded grids are delivered in Cloud Optimized GeoTIFF (COG) format PRISM time series data covers daily (1981-present), monthly (1895-present), and annual (1895-present) temporal periods. A spatial resolution of 800m is available. This approach provides a more comprehensive, spatially continuous view of climate variables.

This custom API tool features a defined workflow designed to automate the entire data processing pipeline from initial request to final output. Upon receiving a user request, the API executes a series of actions, including: 

- Establishing a connection between the user’s request and the PRISM data source. 
- Executing a sequence of processing actions:  
- Download the climate data time series directly from the PRISM server. 
- Automate the extraction of data files from zipped folders.  
- Organize and sort data files into a logical folder structure. 
- Clip raster data to a user defined geographic area of interest (AOI).  
- Calculate key statistics from the processed rasters. 
- Save all calculations to a CSV spreadsheet. 
- Calculate a normalized antecedent precipitation index (NAPI).  
- Calculate effective precipitation using the Soil Conservation Service Curve Number (SCS-CN) methodology. 
- Return the requested dataset to the user in a clean, processed format suitable for immediate analysis and visualization. 

Once started, the API tool creates a logical directory structure to house raw and processed data files. The directory includes the following folders: 

- Downloads – stores raw, zipped data files 
- Metadata – stores raw metadata files 
- Geotiffs – stores raw raster data files  
- Clipped Geotiffs – stores raster data files that are clipped to a new extent 
- Logs – stores log files created during API use, documenting all tool operations 
- Data Records – stores CSV files documenting extracted spatial statistics from processed raster data files
