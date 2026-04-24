import logging
import os
from datetime import date, timedelta
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
import uvicorn
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from app.config import (
    ClickHouseConfig, PostgresConfig, S3Config, AggregationConfig
)
from app.aggregation_service import AggregationService

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration
ch_config = ClickHouseConfig()
pg_config = PostgresConfig()
s3_config = S3Config()
agg_config = AggregationConfig()

# Global instances
agg_service: AggregationService = None
scheduler: AsyncIOScheduler = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager"""
    global agg_service, scheduler
    
    # Startup
    logger.info("Starting Aggregation Service...")
    
    agg_service = AggregationService(ch_config, pg_config, s3_config, agg_config)
    await agg_service.initialize()
    
    # Setup scheduler
    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        agg_service.run_aggregation,
        'interval',
        seconds=agg_config.interval_seconds,
        id='aggregation_job',
        replace_existing=True
    )
    scheduler.start()
    
    logger.info("Aggregation Service started successfully")
    
    yield
    
    # Shutdown
    logger.info("Shutting down Aggregation Service...")
    
    if scheduler:
        scheduler.shutdown()
    if agg_service:
        await agg_service.close()
    
    logger.info("Aggregation Service stopped")


app = FastAPI(
    title="Aggregation Service",
    description="Service for computing business metrics from movie events",
    version="1.0.0",
    lifespan=lifespan
)


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": "aggregation-service"}


@app.post("/aggregate")
async def trigger_aggregation(
    target_date: date = Query(
        default=None,
        description="Date to aggregate (defaults to yesterday)"
    )
):
    """
    Manually trigger aggregation for a specific date.
    
    If no date provided, aggregates yesterday's data.
    """
    if target_date is None:
        target_date = date.today() - timedelta(days=1)
    
    try:
        result = await agg_service.run_aggregation(target_date)
        return JSONResponse(content=result)
    except Exception as e:
        logger.error(f"Aggregation failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/aggregate/range")
async def trigger_aggregation_range(
    start_date: date = Query(..., description="Start date (inclusive)"),
    end_date: date = Query(..., description="End date (inclusive)")
):
    """
    Manually trigger aggregation for a date range.
    """
    if start_date > end_date:
        raise HTTPException(status_code=400, detail="start_date must be <= end_date")
    
    try:
        results = await agg_service.run_aggregation_range(start_date, end_date)
        return JSONResponse(content={'results': results})
    except Exception as e:
        logger.error(f"Range aggregation failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/metrics/{target_date}")
async def get_metrics(target_date: date):
    """
    Get aggregated metrics for a specific date.
    """
    try:
        aggregates = await agg_service.pg_client.get_aggregates_for_date(target_date)
        return JSONResponse(content=aggregates)
    except Exception as e:
        logger.error(f"Failed to get metrics: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/scheduler/status")
async def scheduler_status():
    """Get scheduler status"""
    if not scheduler:
        return {"running": False}
    
    jobs = scheduler.get_jobs()
    return {
        "running": scheduler.running,
        "jobs": [
            {
                "id": job.id,
                "next_run": str(job.next_run_time) if job.next_run_time else None,
                "trigger": str(job.trigger)
            }
            for job in jobs
        ]
    }


@app.post("/scheduler/pause")
async def pause_scheduler():
    """Pause the scheduler"""
    if scheduler:
        scheduler.pause()
        return {"status": "paused"}
    return {"status": "not_running"}


@app.post("/scheduler/resume")
async def resume_scheduler():
    """Resume the scheduler"""
    if scheduler:
        scheduler.resume()
        return {"status": "resumed"}
    return {"status": "not_running"}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8001)
