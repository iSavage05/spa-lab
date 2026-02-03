import threading
import pandas as pd
import numpy as np
import logging
import time
import os
from collections import deque
import json
from datetime import datetime, timedelta

from confluent_kafka import Consumer

import dash
from dash.dependencies import Output, Input, State
from dash import dcc, html, dash_table
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc
import plotly.graph_objs as go
from plotly.subplots import make_subplots

from sklearn.ensemble import IsolationForest
from sklearn.cluster import KMeans

# --------------------------------------------------
# Logging
# --------------------------------------------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

# --------------------------------------------------
# Global shared state
# --------------------------------------------------
data_lock = threading.Lock()

plant_types = [
    "Gas Plant",
    "Wind Farm",
    "Solar Farm",
    "Hydroelectric Plant"
]

plant_features = {
    "Gas Plant": ["power_output", "demand", "fuel_consumption", "emissions"],
    "Wind Farm": ["power_output", "demand", "wind_speed", "turbine_efficiency"],
    "Solar Farm": ["power_output", "demand", "solar_radiation", "panel_temperature"],
    "Hydroelectric Plant": ["power_output", "demand", "water_flow_rate", "turbine_rotation_speed"],
}

# Feature units for better root-cause explanations
feature_units = {
    "power_output": "MW",
    "demand": "MW",
    "fuel_consumption": "kg/hr",
    "emissions": "kg/hr",
    "wind_speed": "m/s",
    "turbine_efficiency": "%",
    "solar_radiation": "W/m²",
    "panel_temperature": "°C",
    "water_flow_rate": "m³/s",
    "turbine_rotation_speed": "RPM",
}

window_size = 500

data_store = {
    p: {
        "data": deque(maxlen=window_size),
        # outliers DataFrame will include:
        #   - original feature values
        #   - anomaly_score (float)
        #   - root_cause_feature (str)
        #   - root_cause_explanation (str) - human-readable explanation
        #   - feature_contributions (dict serialized as JSON string)
        #   - anomaly_shape (str) - shape classification: spike, dip, oscillation, drift, irregular
        #   - shape_features (JSON string) - computed shape descriptors
        "outliers": pd.DataFrame(),
        # Store normal ranges for root-cause analysis
        "normal_ranges": {},
    }
    for p in plant_types
}

# --------------------------------------------------
# Kafka Consumer
# --------------------------------------------------
def kafka_consumer_thread():
    logging.info("Kafka consumer starting...")

    # Use environment variable if set, otherwise default to kafka:9092
    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

    conf = {
        "bootstrap.servers": kafka_bootstrap,
        "group.id": "dash-consumer",
        "auto.offset.reset": "latest",
    }

    consumer = Consumer(conf)
    consumer.subscribe(["energy_stream"])

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logging.error(msg.error())
            continue

        data = json.loads(msg.value().decode("utf-8"))

        plant_type = data.get("plant_type")
        if plant_type not in plant_types:
            continue

        try:
            data["timestamp"] = pd.to_datetime(data["timestamp"])
        except Exception as e:
            logging.error(f"Bad timestamp: {data.get('timestamp')}")
            continue

        with data_lock:
            data_store[plant_type]["data"].append(data)
            logging.info(f"[KAFKA] {plant_type} | total={len(data_store[plant_type]['data'])}")


# --------------------------------------------------
# Root-Cause Analysis Functions
# --------------------------------------------------
def _compute_normal_ranges(df, features):
    """
    Compute normal ranges for features using percentiles from non-anomalous data.
    Returns a dict mapping feature_name -> (p25, p75, mean, std)
    """
    ranges = {}
    for feat in features:
        if feat not in df.columns:
            continue
        values = df[feat].dropna()
        if len(values) < 5:
            continue
        ranges[feat] = {
            "p25": float(values.quantile(0.25)),
            "p75": float(values.quantile(0.75)),
            "mean": float(values.mean()),
            "std": float(values.std()),
            "min": float(values.min()),
            "max": float(values.max()),
        }
    return ranges


def _compute_mutual_information(x, y, bins=10):
    """
    Compute mutual information between two continuous variables using histogram-based estimation.
    MI(X,Y) = H(X) + H(Y) - H(X,Y)
    """
    try:
        # Remove NaN values
        mask = ~(np.isnan(x) | np.isnan(y))
        x_clean = x[mask]
        y_clean = y[mask]
        
        if len(x_clean) < 3:
            return 0.0
        
        # Normalize to [0, 1] for binning
        x_norm = (x_clean - x_clean.min()) / (x_clean.max() - x_clean.min() + 1e-10)
        y_norm = (y_clean - y_clean.min()) / (y_clean.max() - y_clean.min() + 1e-10)
        
        # Compute 2D histogram
        hist_xy, _, _ = np.histogram2d(x_norm, y_norm, bins=bins)
        hist_x, _ = np.histogram(x_norm, bins=bins)
        hist_y, _ = np.histogram(y_norm, bins=bins)
        
        # Normalize to probabilities
        hist_xy = hist_xy / (hist_xy.sum() + 1e-10)
        hist_x = hist_x / (hist_x.sum() + 1e-10)
        hist_y = hist_y / (hist_y.sum() + 1e-10)
        
        # Compute entropies
        h_x = -np.sum(hist_x[hist_x > 0] * np.log2(hist_x[hist_x > 0] + 1e-10))
        h_y = -np.sum(hist_y[hist_y > 0] * np.log2(hist_y[hist_y > 0] + 1e-10))
        h_xy = -np.sum(hist_xy[hist_xy > 0] * np.log2(hist_xy[hist_xy > 0] + 1e-10))
        
        mi = h_x + h_y - h_xy
        return max(0.0, float(mi))
    except Exception:
        return 0.0


def _compute_cross_correlation(x, y, max_lag=3):
    """
    Compute cross-correlation between two time series with lag analysis.
    Returns the maximum correlation and the lag at which it occurs.
    """
    try:
        # Remove NaN values
        mask = ~(np.isnan(x) | np.isnan(y))
        x_clean = x[mask]
        y_clean = y[mask]
        
        if len(x_clean) < max_lag + 2:
            return 0.0, 0
        
        # Normalize
        x_norm = (x_clean - np.mean(x_clean)) / (np.std(x_clean) + 1e-10)
        y_norm = (y_clean - np.mean(y_clean)) / (np.std(y_clean) + 1e-10)
        
        max_corr = 0.0
        best_lag = 0
        
        for lag in range(-max_lag, max_lag + 1):
            if lag < 0:
                x_shifted = x_norm[-lag:]
                y_shifted = y_norm[:len(x_shifted)]
            elif lag > 0:
                x_shifted = x_norm[:-lag] if lag > 0 else x_norm
                y_shifted = y_norm[lag:]
            else:
                x_shifted = x_norm
                y_shifted = y_norm
            
            if len(x_shifted) < 3:
                continue
            
            corr = np.abs(np.corrcoef(x_shifted, y_shifted)[0, 1])
            if not np.isfinite(corr):
                corr = 0.0
            
            if corr > max_corr:
                max_corr = corr
                best_lag = lag
        
        return float(max_corr), best_lag
    except Exception:
        return 0.0, 0


def _compute_temporal_precedence(df, anomaly_idx, feature1, feature2, window=10):
    """
    Determine which feature changed first before the anomaly.
    Returns: 1 if feature1 leads, -1 if feature2 leads, 0 if unclear
    """
    try:
        start_idx = max(0, anomaly_idx - window)
        window_data = df.iloc[start_idx:anomaly_idx]
        
        if len(window_data) < 3:
            return 0
        
        if feature1 not in window_data.columns or feature2 not in window_data.columns:
            return 0
        
        f1_values = window_data[feature1].values
        f2_values = window_data[feature2].values
        
        # Compute rate of change (first derivative)
        f1_diff = np.diff(f1_values)
        f2_diff = np.diff(f2_values)
        
        # Compute variance of changes (higher variance = more change)
        f1_var = np.var(f1_diff) if len(f1_diff) > 0 else 0
        f2_var = np.var(f2_diff) if len(f2_diff) > 0 else 0
        
        # Check which feature started changing earlier (earlier non-zero changes)
        f1_early_change = np.sum(np.abs(f1_diff[:len(f1_diff)//2])) if len(f1_diff) > 0 else 0
        f2_early_change = np.sum(np.abs(f2_diff[:len(f2_diff)//2])) if len(f2_diff) > 0 else 0
        
        if f1_early_change > f2_early_change * 1.2:
            return 1  # feature1 leads
        elif f2_early_change > f1_early_change * 1.2:
            return -1  # feature2 leads
        else:
            return 0  # unclear
    except Exception:
        return 0


def _identify_root_cause_feature(row, plant_type, normal_ranges, features, feature_contributions, 
                                  anomaly_shape, full_data_df, anomaly_idx):
    """
    Mathematical root cause attribution using:
    1. Cross-correlation analysis (temporal relationships)
    2. Mutual Information (information-theoretic dependencies)
    3. Temporal precedence (which feature changed first)
    4. Statistical deviation (z-scores)
    5. Anomaly shape-aware analysis
    
    Returns the feature most likely to be the root cause based on mathematical evidence.
    """
    if not normal_ranges or not features or len(features) < 2:
        if feature_contributions:
            return max(feature_contributions, key=feature_contributions.get)
        return None
    
    # Step 1: Identify the most anomalous feature (target)
    anomalous_feature = None
    max_deviation = 0
    feature_deviations = {}
    
    for feat in features:
        if feat not in normal_ranges or feat not in row:
            continue
        normal = normal_ranges[feat]
        actual = row.get(feat)
        if actual is None or not np.isfinite(actual):
            continue
        
        mean_val = normal["mean"]
        std_val = normal["std"]
        if std_val > 0:
            z_score = abs((actual - mean_val) / std_val)
            feature_deviations[feat] = z_score
            if z_score > max_deviation:
                max_deviation = z_score
                anomalous_feature = feat
    
    if anomalous_feature is None:
        if feature_contributions:
            return max(feature_contributions, key=feature_contributions.get)
        return None
    
    # Step 2: Compute root cause scores for all other features
    candidate_features = [f for f in features if f != anomalous_feature]
    root_cause_scores = {}
    
    # Get historical data for correlation analysis
    historical_data = None
    if full_data_df is not None and len(full_data_df) > 20:
        historical_data = full_data_df.copy()
        # Use last 100 points for correlation analysis
        historical_data = historical_data.tail(100)
    
    for candidate in candidate_features:
        if candidate not in normal_ranges or candidate not in row:
            continue
        
        score = 0.0
        normal = normal_ranges[candidate]
        actual = row.get(candidate)
        
        if actual is None or not np.isfinite(actual):
            continue
        
        # Component 1: Statistical deviation (z-score) - weight: 0.25
        mean_val = normal["mean"]
        std_val = normal["std"]
        if std_val > 0:
            z_score = abs((actual - mean_val) / std_val)
            score += z_score * 0.25
        
        # Component 2: Cross-correlation with anomalous feature - weight: 0.30
        if historical_data is not None:
            try:
                if anomalous_feature in historical_data.columns and candidate in historical_data.columns:
                    x_series = historical_data[anomalous_feature].values
                    y_series = historical_data[candidate].values
                    max_corr, lag = _compute_cross_correlation(y_series, x_series, max_lag=3)
                    # Positive lag means candidate leads anomalous feature (good for root cause)
                    lag_bonus = 1.0 if lag < 0 else (0.7 if lag == 0 else 0.4)
                    score += max_corr * lag_bonus * 0.30
            except Exception:
                pass
        
        # Component 3: Mutual Information - weight: 0.20
        if historical_data is not None:
            try:
                if anomalous_feature in historical_data.columns and candidate in historical_data.columns:
                    x_series = historical_data[anomalous_feature].values
                    y_series = historical_data[candidate].values
                    mi = _compute_mutual_information(y_series, x_series)
                    # Normalize MI (typically 0-2 for continuous vars)
                    mi_normalized = min(mi / 2.0, 1.0)
                    score += mi_normalized * 0.20
            except Exception:
                pass
        
        # Component 4: Temporal precedence - weight: 0.15
        if full_data_df is not None and anomaly_idx is not None:
            try:
                precedence = _compute_temporal_precedence(full_data_df, anomaly_idx, candidate, anomalous_feature)
                if precedence > 0:  # Candidate leads
                    score += 0.15
                elif precedence < 0:  # Anomalous feature leads (candidate is less likely)
                    score += 0.05
            except Exception:
                pass
        
        # Component 5: Feature contribution from model - weight: 0.10
        if feature_contributions:
            contrib = feature_contributions.get(candidate, 0)
            score += contrib * 0.10
        
        # Component 6: Anomaly shape-aware adjustment
        # For spikes/dips: prefer features with high correlation
        # For drift: prefer features with consistent trends
        # For oscillation: prefer features with high mutual information
        if anomaly_shape == "spike" or anomaly_shape == "dip":
            # Prefer features with strong correlation
            if historical_data is not None:
                try:
                    if anomalous_feature in historical_data.columns and candidate in historical_data.columns:
                        x_series = historical_data[anomalous_feature].values
                        y_series = historical_data[candidate].values
                        corr = np.abs(np.corrcoef(x_series, y_series)[0, 1])
                        if np.isfinite(corr):
                            score += corr * 0.05
                except Exception:
                    pass
        elif anomaly_shape == "drift":
            # Prefer features with consistent deviation
            if z_score > 1.0:  # Already computed above
                score += 0.05
        
        root_cause_scores[candidate] = score
    
    # Step 3: Select root cause with highest score
    if root_cause_scores:
        root_cause = max(root_cause_scores, key=root_cause_scores.get)
        # Only return if score is above threshold (0.1)
        if root_cause_scores[root_cause] >= 0.1:
            return root_cause
    
    # Fallback: use feature contributions excluding anomalous feature
    if feature_contributions:
        contribs_excluding_anomalous = {
            k: v for k, v in feature_contributions.items() 
            if k != anomalous_feature
        }
        if contribs_excluding_anomalous:
            return max(contribs_excluding_anomalous, key=contribs_excluding_anomalous.get)
    
    # Final fallback
    return anomalous_feature


def _generate_root_cause_explanation(row, root_cause_feature, anomalous_feature, plant_type, 
                                      normal_ranges, features, root_cause_score=None, 
                                      correlation=None, mi_score=None):
    """
    Generate a human-readable root-cause explanation based on mathematical analysis.
    Includes statistical evidence (correlation, mutual information, deviation).
    """
    if root_cause_feature not in normal_ranges:
        return f"{root_cause_feature} identified as root cause via statistical analysis"

    normal = normal_ranges[root_cause_feature]
    actual_value = row.get(root_cause_feature)
    
    if actual_value is None or not np.isfinite(actual_value):
        return f"{root_cause_feature} has invalid value"

    unit = feature_units.get(root_cause_feature, "")
    unit_str = f" {unit}" if unit else ""
    
    mean_val = normal["mean"]
    p25 = normal["p25"]
    p75 = normal["p75"]
    std_val = normal.get("std", 0)
    
    # Compute z-score
    if std_val > 0:
        z_score = abs((actual_value - mean_val) / std_val)
    else:
        z_score = 0
    
    # Determine if value is above or below normal
    if actual_value > p75:
        deviation_pct = ((actual_value - mean_val) / mean_val * 100) if mean_val > 0 else 0
        direction = "high"
    elif actual_value < p25:
        deviation_pct = ((mean_val - actual_value) / mean_val * 100) if mean_val > 0 else 0
        direction = "low"
    else:
        deviation_pct = 0
        direction = "within normal range"
    
    # Build explanation with statistical evidence
    explanation = f"Root cause (statistical analysis): {root_cause_feature.replace('_', ' ')} "
    explanation += f"shows {direction} ({actual_value:.1f}{unit_str}, z-score: {z_score:.2f}). "
    
    # Add statistical evidence
    if correlation is not None and correlation > 0.3:
        explanation += f"Strong correlation ({correlation:.2f}) with {anomalous_feature.replace('_', ' ')}. "
    
    if mi_score is not None and mi_score > 0.1:
        explanation += f"High mutual information ({mi_score:.2f}) indicates dependency. "
    
    if root_cause_score is not None:
        explanation += f"Root cause score: {root_cause_score:.3f} (combines deviation, correlation, MI, temporal precedence). "
    
    # Add actionable insight
    if root_cause_feature != anomalous_feature:
        explanation += f"This feature's deviation likely caused the anomaly in {anomalous_feature.replace('_', ' ')}."
    else:
        explanation += "This feature's deviation is the primary anomaly indicator."
    
    return explanation


# --------------------------------------------------
# Anomaly Shape Fingerprinting Functions
# --------------------------------------------------
def _extract_temporal_context(anomaly_timestamp, full_data_df, feature_name, window_size=5):
    """
    Extract a temporal context window around an anomaly timestamp.
    Returns T-window_size to T+window_size data points for the given feature.
    
    Args:
        anomaly_timestamp: Timestamp of the anomaly
        full_data_df: DataFrame with all data points (sorted by timestamp)
        feature_name: Feature to extract context for
        window_size: Number of points before and after (default 5)
    
    Returns:
        context_window: Series of values around the anomaly, or None if insufficient data
        context_timestamps: Series of timestamps, or None
    """
    try:
        # Ensure timestamp is datetime
        anomaly_ts = pd.to_datetime(anomaly_timestamp)
        full_data_df = full_data_df.copy()
        full_data_df["timestamp"] = pd.to_datetime(full_data_df["timestamp"])
        full_data_df = full_data_df.sort_values("timestamp")
        
        # Find the index of the anomaly in the full dataset
        time_diffs = (full_data_df["timestamp"] - anomaly_ts).abs()
        anomaly_idx = time_diffs.idxmin()
        anomaly_pos = full_data_df.index.get_loc(anomaly_idx)
        
        # Extract window: T-window_size to T+window_size
        start_idx = max(0, anomaly_pos - window_size)
        end_idx = min(len(full_data_df), anomaly_pos + window_size + 1)
        
        window_data = full_data_df.iloc[start_idx:end_idx]
        
        if len(window_data) < 3:  # Need at least 3 points
            return None, None
        
        if feature_name not in window_data.columns:
            return None, None
        
        context_values = window_data[feature_name].values
        context_timestamps = window_data["timestamp"].values
        
        # Check for valid numeric values
        if not all(pd.notna(context_values)):
            return None, None
        
        return context_values, context_timestamps
    except Exception as e:
        logging.error(f"Temporal context extraction failed: {e}")
        return None, None


def _compute_shape_features(context_values, normal_mean=None):
    """
    Compute lightweight shape descriptors from a temporal context window.
    
    Features computed:
    - max_deviation: Maximum absolute deviation from mean
    - slope_before: Slope of line fit to first half of window
    - slope_after: Slope of line fit to second half of window
    - variance: Variance within the window
    - duration_above: Number of points above normal mean
    - duration_below: Number of points below normal mean
    - sign_changes: Number of sign changes in first differences (oscillation indicator)
    - peak_position: Position of maximum absolute value (normalized 0-1)
    
    Returns:
        dict of shape features
    """
    try:
        if context_values is None or len(context_values) < 3:
            return None
        
        values = np.array(context_values, dtype=float)
        n = len(values)
        
        # Use provided normal_mean or compute from window
        if normal_mean is None:
            normal_mean = np.mean(values)
        
        # Max deviation from mean
        deviations = np.abs(values - normal_mean)
        max_deviation = float(np.max(deviations))
        
        # Slopes: fit linear trend to first and second half
        mid = n // 2
        x_indices = np.arange(n)
        
        # Slope before (first half)
        if mid > 1:
            x_before = x_indices[:mid]
            y_before = values[:mid]
            slope_before = float(np.polyfit(x_before, y_before, 1)[0]) if len(x_before) > 1 else 0.0
        else:
            slope_before = 0.0
        
        # Slope after (second half)
        if n - mid > 1:
            x_after = x_indices[mid:]
            y_after = values[mid:]
            slope_after = float(np.polyfit(x_after, y_after, 1)[0]) if len(x_after) > 1 else 0.0
        else:
            slope_after = 0.0
        
        # Variance
        variance = float(np.var(values))
        
        # Duration above/below normal
        duration_above = int(np.sum(values > normal_mean))
        duration_below = int(np.sum(values < normal_mean))
        
        # Sign changes (oscillation indicator)
        if n > 1:
            diffs = np.diff(values)
            sign_changes = int(np.sum(np.diff(np.sign(diffs)) != 0))
        else:
            sign_changes = 0
        
        # Peak position (where max absolute deviation occurs)
        peak_idx = int(np.argmax(deviations))
        peak_position = float(peak_idx / (n - 1)) if n > 1 else 0.5
        
        return {
            "max_deviation": max_deviation,
            "slope_before": slope_before,
            "slope_after": slope_after,
            "variance": variance,
            "duration_above": duration_above,
            "duration_below": duration_below,
            "sign_changes": sign_changes,
            "peak_position": peak_position,
        }
    except Exception as e:
        logging.error(f"Shape feature computation failed: {e}")
        return None


def _classify_anomaly_shape(shape_features):
    """
    Classify anomaly into shape categories using rule-based logic with balanced thresholds.
    
    Categories:
    - "spike": Sharp rise + sharp fall (high slopes, peak in middle)
    - "dip": Sharp fall + recovery (negative slopes, low values)
    - "oscillation": Multiple sign changes (high sign_changes)
    - "drift": Gradual monotonic change (low variance, consistent slope)
    - "irregular": Does not fit above patterns
    
    Returns:
        shape_label: string classification
    """
    if shape_features is None:
        return "irregular"
    
    try:
        max_dev = abs(shape_features.get("max_deviation", 0))
        slope_before = shape_features.get("slope_before", 0)
        slope_after = shape_features.get("slope_after", 0)
        variance = shape_features.get("variance", 0)
        sign_changes = shape_features.get("sign_changes", 0)
        peak_pos = shape_features.get("peak_position", 0.5)
        duration_above = shape_features.get("duration_above", 0)
        duration_below = shape_features.get("duration_below", 0)
        
        # Normalize slopes by max_deviation for relative comparison
        if max_dev > 0:
            rel_slope_before = abs(slope_before) / max_dev
            rel_slope_after = abs(slope_after) / max_dev
        else:
            rel_slope_before = 0
            rel_slope_after = 0
        
        # Score-based approach: check all patterns and pick the best match
        scores = {
            "spike": 0.0,
            "dip": 0.0,
            "oscillation": 0.0,
            "drift": 0.0,
            "irregular": 0.5  # Base score for irregular
        }
        
        # Score 1: Spike (sharp rise then fall, peak in middle)
        spike_score = 0.0
        if slope_before > 0 and slope_after < 0:  # Rise then fall
            spike_score += 0.5  # Increased weight
        if rel_slope_before > 0.05:  # Even more lenient threshold
            spike_score += 0.3
        if rel_slope_after < -0.05:  # Even more lenient threshold
            spike_score += 0.3
        if 0.1 <= peak_pos <= 0.9:  # Very lenient peak position
            spike_score += 0.15
        if duration_above >= duration_below * 0.5:  # Very lenient
            spike_score += 0.1
        # Bonus if sign changes are low (not oscillatory)
        if sign_changes <= 2:
            spike_score += 0.15
        scores["spike"] = spike_score
        
        # Score 2: Dip (sharp fall then recovery, low values)
        dip_score = 0.0
        if slope_before < 0 and slope_after > 0:  # Fall then rise
            dip_score += 0.5  # Increased weight
        if rel_slope_before < -0.05:  # Even more lenient threshold
            dip_score += 0.3
        if rel_slope_after > 0.05:  # Even more lenient threshold
            dip_score += 0.3
        if 0.1 <= peak_pos <= 0.9:  # Very lenient trough position
            dip_score += 0.15
        if duration_below >= duration_above * 0.5:  # Very lenient
            dip_score += 0.1
        # Bonus if sign changes are low (not oscillatory)
        if sign_changes <= 2:
            dip_score += 0.15
        scores["dip"] = dip_score
        
        # Score 3: Oscillation (multiple sign changes, but very strict to avoid dominance)
        oscillation_score = 0.0
        if sign_changes >= 6:  # Very strict: need 6+ sign changes for high score
            oscillation_score += 0.6
        elif sign_changes >= 5:
            oscillation_score += 0.4
        elif sign_changes >= 4:
            oscillation_score += 0.2
        elif sign_changes >= 3:
            oscillation_score += 0.05  # Very low score for 3 sign changes
        # Require both high variance AND weak trends for oscillation
        if variance > max_dev * 0.25 and abs(slope_before) < max_dev * 0.05 and abs(slope_after) < max_dev * 0.05:
            oscillation_score += 0.2
        elif variance > max_dev * 0.3:  # Very high variance alone
            oscillation_score += 0.1
        scores["oscillation"] = oscillation_score
        
        # Score 4: Drift (gradual monotonic change)
        drift_score = 0.0
        if abs(slope_before) > 0 and abs(slope_after) > 0:
            if np.sign(slope_before) == np.sign(slope_after):  # Same direction
                drift_score += 0.4  # Increased weight
        if variance < max_dev * 0.25:  # More lenient: variance < 25% of max deviation
            drift_score += 0.3
        if abs(slope_before) > 0.03 and abs(slope_after) > 0.03:  # More lenient (was 0.05)
            drift_score += 0.2
        if sign_changes <= 2:  # More lenient: allow up to 2 sign changes (was 1)
            drift_score += 0.1
        scores["drift"] = drift_score
        
        # Find the shape with highest score
        best_shape = max(scores, key=scores.get)
        best_score = scores[best_shape]
        
        # If multiple shapes have similar scores, prefer more specific patterns
        # (spike/dip/drift) over oscillation/irregular for better diversity
        sorted_shapes = sorted(scores.items(), key=lambda x: x[1], reverse=True)
        if len(sorted_shapes) >= 2:
            second_best_score = sorted_shapes[1][1]
            # If scores are very close (within 0.1), prefer specific shapes
            if best_score - second_best_score < 0.1 and best_score >= 0.3:
                # Prefer spike/dip/drift over oscillation/irregular when tied
                preferred_shapes = ["spike", "dip", "drift"]
                if sorted_shapes[0][0] in preferred_shapes and sorted_shapes[1][0] not in preferred_shapes:
                    best_shape = sorted_shapes[0][0]
                    best_score = sorted_shapes[0][1]
                elif sorted_shapes[1][0] in preferred_shapes and sorted_shapes[0][0] not in preferred_shapes:
                    best_shape = sorted_shapes[1][0]
                    best_score = sorted_shapes[1][1]
        
        # Lowered threshold to 0.3 for more diversity (was 0.4)
        if best_score >= 0.3:
            return best_shape
        else:
            return "irregular"
            
    except Exception as e:
        logging.error(f"Shape classification failed: {e}")
        return "irregular"




def _compute_feature_contributions(model, x_row, feature_names, column_means):
    """
    Approximate feature-level contribution for an Isolation Forest score.
    """
    try:
        # Convert to numpy array first, then to DataFrame to avoid warnings
        x_array = np.asarray(x_row, dtype=float).reshape(1, -1)
        x_df = pd.DataFrame(x_array, columns=feature_names)
        base_score = float(-model.decision_function(x_df)[0])

        deltas = []
        for idx, fname in enumerate(feature_names):
            x_perturbed = np.array(x_row, dtype=float).copy()
            target = column_means.get(fname, float(x_perturbed[idx]))
            x_perturbed[idx] = x_perturbed[idx] + 0.2 * (target - x_perturbed[idx])
            x_perturbed_array = x_perturbed.reshape(1, -1)
            x_perturbed_df = pd.DataFrame(x_perturbed_array, columns=feature_names)
            new_score = float(-model.decision_function(x_perturbed_df)[0])
            deltas.append(abs(new_score - base_score))

        deltas = np.asarray(deltas, dtype=float)
        total = deltas.sum()
        if not np.isfinite(total) or total == 0.0:
            n = len(feature_names)
            uniform = {fname: 1.0 / n for fname in feature_names}
            return base_score, uniform

        contribs = deltas / total
        contrib_dict = {fname: float(contribs[i]) for i, fname in enumerate(feature_names)}
        return base_score, contrib_dict
    except Exception as exc:
        logging.error(f"Feature contribution computation failed: {exc}")
        return float("nan"), {}


def perform_outlier_detection():
    """
    Periodically train an IsolationForest model per plant type and identify outliers.
    For each outlier, compute:
    - anomaly_score
    - feature contributions
    - root_cause_feature (max contribution)
    - root_cause_explanation (human-readable explanation)
    """
    while True:
        with data_lock:
            for plant_type in plant_types:
                records = list(data_store[plant_type]["data"])
                if len(records) < 30:
                    continue

                df = pd.DataFrame(records)
                features = plant_features[plant_type]

                df = df.dropna(subset=features)
                if df.empty:
                    continue

                X = df[features].astype(float)

                model = IsolationForest(contamination=0.05, random_state=42)
                preds = model.fit_predict(X)

                outlier_mask = preds == -1
                outliers = df[outlier_mask].copy().reset_index(drop=True)
                normal_data = df[~outlier_mask].copy()

                # Compute normal ranges from non-anomalous data
                normal_ranges = _compute_normal_ranges(normal_data, features)
                data_store[plant_type]["normal_ranges"] = normal_ranges

                if outliers.empty:
                    data_store[plant_type]["outliers"] = pd.DataFrame()
                    continue

                col_means = X.mean(axis=0).to_dict()

                anomaly_scores = []
                root_causes = []
                root_explanations = []
                feature_contrib_json = []

                # First pass: compute anomaly shapes (needed for root cause attribution)
                anomaly_shapes_prelim = []
                normal_means = {feat: normal_ranges.get(feat, {}).get("mean", col_means.get(feat, 0)) 
                               for feat in features}
                
                for idx, row in outliers.iterrows():
                    try:
                        # Find most anomalous feature for shape analysis
                        anomalous_feature = None
                        max_dev = 0
                        for feat in features:
                            if feat in normal_ranges and feat in row:
                                normal = normal_ranges[feat]
                                actual = row.get(feat)
                                if actual is not None and np.isfinite(actual):
                                    std_val = normal["std"]
                                    if std_val > 0:
                                        z_score = abs((actual - normal["mean"]) / std_val)
                                        if z_score > max_dev:
                                            max_dev = z_score
                                            anomalous_feature = feat
                        
                        if anomalous_feature is None:
                            anomaly_shapes_prelim.append("irregular")
                            continue
                        
                        # Extract temporal context and classify shape
                        context_values, _ = _extract_temporal_context(
                            row["timestamp"], df, anomalous_feature, window_size=5
                        )
                        if context_values is not None:
                            normal_mean = normal_means.get(anomalous_feature, 0)
                            shape_feats = _compute_shape_features(context_values, normal_mean)
                            if shape_feats:
                                shape_label = _classify_anomaly_shape(shape_feats)
                                anomaly_shapes_prelim.append(shape_label)
                            else:
                                anomaly_shapes_prelim.append("irregular")
                        else:
                            anomaly_shapes_prelim.append("irregular")
                    except Exception:
                        anomaly_shapes_prelim.append("irregular")
                
                # Second pass: root cause attribution with shape information
                for idx, (row_idx, row) in enumerate(outliers.iterrows()):
                    try:
                        x_row = row[features].values.astype(float)
                        score, contribs = _compute_feature_contributions(
                            model, x_row, features, col_means
                        )

                        if not np.isfinite(score):
                            score = float("nan")

                        if contribs:
                            # Find most anomalous feature
                            anomalous_feature = None
                            max_dev = 0
                            for feat in features:
                                if feat in normal_ranges and feat in row:
                                    normal = normal_ranges[feat]
                                    actual = row.get(feat)
                                    if actual is not None and np.isfinite(actual):
                                        std_val = normal["std"]
                                        if std_val > 0:
                                            z_score = abs((actual - normal["mean"]) / std_val)
                                            if z_score > max_dev:
                                                max_dev = z_score
                                                anomalous_feature = feat
                            
                            if anomalous_feature is None:
                                anomalous_feature = max(contribs, key=contribs.get)
                            
                            # Get anomaly shape for this row
                            anomaly_shape = anomaly_shapes_prelim[idx] if idx < len(anomaly_shapes_prelim) else "irregular"
                            
                            # Find anomaly index in full dataframe
                            anomaly_idx = None
                            try:
                                time_diffs = (df["timestamp"] - row["timestamp"]).abs()
                                anomaly_idx = time_diffs.idxmin()
                                anomaly_pos = df.index.get_loc(anomaly_idx)
                            except Exception:
                                pass
                            
                            # Mathematical root cause attribution
                            root_feature = _identify_root_cause_feature(
                                row, plant_type, normal_ranges, features, contribs,
                                anomaly_shape, df, anomaly_pos
                            )
                            contrib_payload = json.dumps(contribs)
                            
                            # Compute correlation and MI for explanation
                            correlation = None
                            mi_score = None
                            root_cause_score = None
                            if root_feature and anomalous_feature and root_feature != anomalous_feature:
                                try:
                                    if len(df) > 20:
                                        hist_data = df.tail(100)
                                        if root_feature in hist_data.columns and anomalous_feature in hist_data.columns:
                                            x_series = hist_data[anomalous_feature].values
                                            y_series = hist_data[root_feature].values
                                            correlation, _ = _compute_cross_correlation(y_series, x_series, max_lag=3)
                                            mi_score = _compute_mutual_information(y_series, x_series)
                                except Exception:
                                    pass
                            
                            # Generate explanation with statistical evidence
                            explanation = _generate_root_cause_explanation(
                                row, root_feature, anomalous_feature, plant_type, 
                                normal_ranges, features, root_cause_score, correlation, mi_score
                            )
                        else:
                            root_feature = None
                            contrib_payload = None
                            explanation = "Attribution unavailable"

                        anomaly_scores.append(score)
                        root_causes.append(root_feature)
                        root_explanations.append(explanation)
                        feature_contrib_json.append(contrib_payload)
                    except Exception as row_exc:
                        logging.error(
                            f"Failed to attribute outlier for {plant_type}: {row_exc}"
                        )
                        anomaly_scores.append(float("nan"))
                        root_causes.append(None)
                        root_explanations.append("Analysis failed")
                        feature_contrib_json.append(None)

                # Ensure lists match DataFrame length before assignment
                if len(anomaly_scores) == len(outliers):
                    outliers["anomaly_score"] = anomaly_scores
                    outliers["root_cause_feature"] = root_causes
                    outliers["root_cause_explanation"] = root_explanations
                    outliers["feature_contributions"] = feature_contrib_json
                else:
                    logging.warning(f"Length mismatch for {plant_type}: scores={len(anomaly_scores)}, outliers={len(outliers)}")
                    continue

                # Shape Fingerprinting: Use root cause feature (already computed above)
                anomaly_shapes = []
                shape_features_list = []
                
                for idx, row in outliers.iterrows():
                    try:
                        # Use root_cause_feature for shape analysis
                        root_feat = row.get("root_cause_feature")
                        if root_feat and root_feat in features:
                            # Extract temporal context window around this anomaly
                            context_values, context_timestamps = _extract_temporal_context(
                                row["timestamp"], df, root_feat, window_size=5
                            )
                            
                            if context_values is not None:
                                # Compute shape features
                                normal_mean = normal_means.get(root_feat, 0)
                                shape_feats = _compute_shape_features(context_values, normal_mean)
                                
                                if shape_feats:
                                    # Classify the shape
                                    shape_label = _classify_anomaly_shape(shape_feats)
                                    anomaly_shapes.append(shape_label)
                                    shape_features_list.append(json.dumps(shape_feats))
                                else:
                                    anomaly_shapes.append("irregular")
                                    shape_features_list.append(None)
                            else:
                                # Insufficient temporal context
                                anomaly_shapes.append("irregular")
                                shape_features_list.append(None)
                        else:
                            # Use preliminary shape if available
                            if idx < len(anomaly_shapes_prelim):
                                anomaly_shapes.append(anomaly_shapes_prelim[idx])
                            else:
                                anomaly_shapes.append("irregular")
                            shape_features_list.append(None)
                    except Exception as shape_exc:
                        logging.error(f"Shape fingerprinting failed for {plant_type}: {shape_exc}")
                        if idx < len(anomaly_shapes_prelim):
                            anomaly_shapes.append(anomaly_shapes_prelim[idx])
                        else:
                            anomaly_shapes.append("irregular")
                        shape_features_list.append(None)
                
                # Ensure shape lists match DataFrame length before assignment
                if len(anomaly_shapes) == len(outliers):
                    outliers["anomaly_shape"] = anomaly_shapes
                    outliers["shape_features"] = shape_features_list
                else:
                    logging.warning(f"Shape list length mismatch for {plant_type}: shapes={len(anomaly_shapes)}, outliers={len(outliers)}")
                    outliers["anomaly_shape"] = ["irregular"] * len(outliers)
                    outliers["shape_features"] = [None] * len(outliers)

                data_store[plant_type]["outliers"] = outliers.tail(100)

                logging.info(
                    f"[OUTLIER] {plant_type}: {len(outliers)} (stored={len(data_store[plant_type]['outliers'])}) "
                    f"shapes={dict(pd.Series(anomaly_shapes).value_counts())}"
                )

        time.sleep(5)


# --------------------------------------------------
# Dash App
# --------------------------------------------------
app = dash.Dash(__name__, external_stylesheets=[dbc.themes.FLATLY])
app.title = "Energy Stream Anomaly Detection"


def _make_plant_section(plant_type, graph_id, contrib_graph_id, details_id):
    """Helper to create plant-specific sections."""
    return dbc.Card(
        [
            dbc.CardHeader(html.H4(plant_type)),
            dbc.CardBody(
                [
                    dcc.Graph(id=graph_id),
                    html.Div(
                        "Click a red anomaly point to see root-cause details.",
                        className="text-muted small mt-1",
                    ),
                    html.Div(
                        id=details_id,
                        className="mt-2",
                    ),
                    dcc.Graph(
                        id=contrib_graph_id,
                        style={"height": "250px", "display": "none"},
                    ),
                ]
            ),
        ],
        className="mb-4",
    )


# Main layout with tabs
app.layout = dbc.Container(
    [
        html.H2("Real-Time Energy Anomaly Detection", className="text-center mb-4"),
        dcc.Interval(id="tick", interval=1000),
        dbc.Tabs(
            [
                dbc.Tab(label="Plant Details", tab_id="tab-details"),
                dbc.Tab(label="Overview Dashboard", tab_id="tab-overview"),
                dbc.Tab(label="Comparison Dashboard", tab_id="tab-comparison"),
                dbc.Tab(label="Trends Dashboard", tab_id="tab-trends"),
                dbc.Tab(label="Shape Analysis", tab_id="tab-shapes"),
            ],
            id="main-tabs",
            active_tab="tab-details",
        ),
        html.Div(id="tab-content"),
    ],
    fluid=True,
)


# Tab content callback
@app.callback(Output("tab-content", "children"), Input("main-tabs", "active_tab"))
def render_tab_content(active_tab):
    if active_tab == "tab-details":
        return html.Div(
            [
                html.Hr(),
                _make_plant_section(
                    "Gas Plant", "graph-gas", "contrib-gas", "details-gas"
                ),
                _make_plant_section(
                    "Wind Farm", "graph-wind", "contrib-wind", "details-wind"
                ),
                _make_plant_section(
                    "Solar Farm", "graph-solar", "contrib-solar", "details-solar"
                ),
                _make_plant_section(
                    "Hydroelectric Plant",
                    "graph-hydro",
                    "contrib-hydro",
                    "details-hydro",
                ),
                html.Hr(),
                dbc.Row(
                    [
                        dbc.Col(
                            [
                                html.H4("Recent Anomalies", className="mb-3"),
                            ],
                            width=9,
                        ),
                        dbc.Col(
                            [
                                html.Label("Filter by Shape:", className="me-2 mb-0", style={"fontWeight": "500"}),
                                dcc.Dropdown(
                                    id="shape-filter",
                                    options=[
                                        {"label": "All Shapes", "value": "all"},
                                        {"label": "Spike", "value": "spike"},
                                        {"label": "Dip", "value": "dip"},
                                        {"label": "Oscillation", "value": "oscillation"},
                                        {"label": "Drift", "value": "drift"},
                                        {"label": "Irregular", "value": "irregular"},
                                    ],
                                    value="all",
                                    clearable=False,
                                    style={"width": "100%"},
                                ),
                            ],
                            width=3,
                            className="d-flex align-items-end",
                        ),
                    ],
                    className="mb-3",
                ),
                dash_table.DataTable(
                    id="anomaly-table",
                    columns=[
                        {"name": "Timestamp", "id": "timestamp"},
                        {"name": "Plant Type", "id": "plant_type"},
                        {"name": "Anomaly Score", "id": "anomaly_score", "type": "numeric", "format": {"specifier": ".3f"}},
                        {"name": "Shape", "id": "anomaly_shape"},
                        {"name": "Root Cause Feature", "id": "root_cause_feature"},
                        {"name": "Root Cause Explanation", "id": "root_cause_explanation"},
                    ],
                    data=[],
                    page_size=10,
                    style_table={
                        "overflowX": "auto",
                        "border": "1px solid #dee2e6",
                        "borderRadius": "4px",
                    },
                    style_cell={
                        "textAlign": "left",
                        "whiteSpace": "normal",
                        "height": "auto",
                        "padding": "12px",
                        "fontFamily": "Arial, sans-serif",
                        "fontSize": "13px",
                        "border": "1px solid #dee2e6",
                    },
                    style_header={
                        "backgroundColor": "#f8f9fa",
                        "fontWeight": "600",
                        "border": "1px solid #dee2e6",
                        "padding": "12px",
                    },
                    style_data={
                        "border": "1px solid #dee2e6",
                    },
                    style_data_conditional=[
                        {
                            "if": {"state": "selected"},
                            "backgroundColor": "#e9ecef",
                        },
                    ],
                ),
            ]
        )
    elif active_tab == "tab-overview":
        return html.Div(
            [
                html.Hr(),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="overview-metrics"), width=12),
                    ],
                    className="mb-4",
                ),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="overview-anomaly-rate"), width=6),
                        dbc.Col(dcc.Graph(id="overview-health-status"), width=6),
                    ],
                    className="mb-4",
                ),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="overview-severity-dist"), width=12),
                    ],
                ),
            ]
        )
    elif active_tab == "tab-comparison":
        return html.Div(
            [
                html.Hr(),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="comparison-power"), width=12),
                    ],
                    className="mb-4",
                ),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="comparison-anomalies"), width=6),
                        dbc.Col(dcc.Graph(id="comparison-correlation"), width=6),
                    ],
                    className="mb-4",
                ),
            ]
        )
    elif active_tab == "tab-trends":
        return html.Div(
            [
                html.Hr(),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="trends-anomaly-timeline"), width=12),
                    ],
                    className="mb-4",
                ),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="trends-hourly-pattern"), width=6),
                        dbc.Col(dcc.Graph(id="trends-anomaly-frequency"), width=6),
                    ],
                    className="mb-4",
                ),
            ]
        )
    elif active_tab == "tab-shapes":
        return html.Div(
            [
                html.Hr(),
                html.H4("Anomaly Shape Distribution", className="mb-3"),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="shape-distribution"), width=6),
                        dbc.Col(dcc.Graph(id="shape-by-plant"), width=6),
                    ],
                    className="mb-4",
                ),
                html.H4("Shape Feature Analysis", className="mb-3"),
                dbc.Row(
                    [
                        dbc.Col(dcc.Graph(id="shape-features"), width=12),
                    ],
                    className="mb-4",
                ),
                html.H4("Anomaly Context Windows", className="mb-3"),
                html.P("Click an anomaly point in Plant Details tab to see its temporal context window here.", className="text-muted"),
                dcc.Graph(id="shape-context-window", style={"display": "none"}),
            ]
        )
    return html.Div("Select a tab")


# Main figures callback (for Plant Details tab)
@app.callback(
    Output("graph-gas", "figure"),
    Output("graph-wind", "figure"),
    Output("graph-solar", "figure"),
    Output("graph-hydro", "figure"),
    Output("anomaly-table", "data"),
    Input("tick", "n_intervals"),
    Input("shape-filter", "value"),
    Input("main-tabs", "active_tab"),
)
def update_main_figures(_, shape_filter, active_tab):
    """Update per-plant time series and anomaly table with shape filtering."""
    # Only update if Plant Details tab is active, otherwise return empty figures
    if active_tab != "tab-details":
        empty_fig = go.Figure().update_layout(title="Switch to Plant Details tab to view")
        return empty_fig, empty_fig, empty_fig, empty_fig, []
    """Update per-plant time series and anomaly table with shape filtering."""
    try:
        with data_lock:
            figs = {}
            all_anomalies = []

            for plant_type, graph_id in [
                ("Gas Plant", "graph-gas"),
                ("Wind Farm", "graph-wind"),
                ("Solar Farm", "graph-solar"),
                ("Hydroelectric Plant", "graph-hydro"),
            ]:
                # Limit data size for performance (use last 500 records)
                data_list = list(data_store[plant_type]["data"])
                df = pd.DataFrame(data_list[-500:]) if len(data_list) > 500 else pd.DataFrame(data_list)
                out = data_store[plant_type]["outliers"]

                if df.empty:
                    figs[graph_id] = go.Figure().update_layout(
                        title=f"{plant_type} (waiting for data...)"
                    )
                    continue

                traces = []
                for f in plant_features[plant_type]:
                    if f not in df.columns:
                        continue
                    traces.append(
                        go.Scatter(
                            x=df["timestamp"],
                            y=df[f],
                            mode="lines",
                            name=f,
                        )
                    )

                if not out.empty and isinstance(out, pd.DataFrame):
                    # Apply shape filter if specified
                    if shape_filter and shape_filter != "all" and "anomaly_shape" in out.columns:
                        out_filtered = out[out["anomaly_shape"] == shape_filter].copy()
                    else:
                        out_filtered = out.copy()
                
                    # Color code markers by shape
                    shape_colors = {
                        "spike": "yellow",
                        "dip": "blue",
                        "oscillation": "purple",
                        "drift": "green",
                        "irregular": "red",
                    }
                    
                    for f in plant_features[plant_type]:
                        if f not in out_filtered or "anomaly_shape" not in out_filtered.columns:
                            continue
                        # Group by shape for different colors
                        unique_shapes = out_filtered["anomaly_shape"].dropna().unique() if "anomaly_shape" in out_filtered.columns else []
                        if len(unique_shapes) == 0:
                            unique_shapes = ["irregular"]
                        
                        for shape in unique_shapes:
                            shape_mask = out_filtered["anomaly_shape"] == shape
                            shape_data = out_filtered[shape_mask]
                            if not shape_data.empty and f in shape_data.columns:
                                traces.append(
                                    go.Scatter(
                                        x=shape_data["timestamp"],
                                        y=shape_data[f],
                                        mode="markers",
                                        marker=dict(
                                            color=shape_colors.get(str(shape), "red"),
                                            size=10,
                                            symbol="circle" if shape == "spike" else "triangle-down" if shape == "dip" else "diamond" if shape == "oscillation" else "square" if shape == "drift" else "x",
                                        ),
                                        name=f"{f} ({shape})" if shape else f"{f} (outlier)",
                                    )
                                )

                    # Build table subset with available columns (only once per plant, outside feature loop)
                    table_cols = ["timestamp", "plant_type", "anomaly_score"]
                    if "anomaly_shape" in out.columns:
                        table_cols.append("anomaly_shape")
                    if "root_cause_feature" in out.columns:
                        table_cols.append("root_cause_feature")
                    if "root_cause_explanation" in out.columns:
                        table_cols.append("root_cause_explanation")
                    
                    subset = out[[col for col in table_cols if col in out.columns]].copy()
                    if "timestamp" in subset.columns:
                        subset["timestamp"] = subset["timestamp"].astype(str)
                    
                    # Apply shape filter to table
                    if shape_filter and shape_filter != "all" and "anomaly_shape" in subset.columns:
                        subset = subset[subset["anomaly_shape"] == shape_filter]
                    
                    all_anomalies.append(subset)

                fig = go.Figure(traces)
                fig.update_layout(title=plant_type, height=400)
                figs[graph_id] = fig

        if all_anomalies:
            try:
                table_df = pd.concat(all_anomalies, ignore_index=True)
                
                # Deduplicate by timestamp + plant_type to ensure one row per unique anomaly
                if "timestamp" in table_df.columns and "plant_type" in table_df.columns:
                    # Convert timestamp to string for comparison if needed
                    table_df["timestamp"] = table_df["timestamp"].astype(str)
                    # Drop duplicates based on timestamp and plant_type, keep the first occurrence
                    table_df = table_df.drop_duplicates(subset=["timestamp", "plant_type"], keep="first")
                    # Sort by timestamp descending (most recent first)
                    table_df = table_df.sort_values("timestamp", ascending=False)
                    # Limit to most recent 50 anomalies for performance
                    table_df = table_df.head(50)
                
                table_data = table_df.to_dict("records")
            except Exception as e:
                logging.error(f"Error building anomaly table: {e}")
                table_data = []
        else:
            table_data = []

    except Exception as e:
        logging.error(f"Error updating main figures: {e}")
        import traceback
        logging.error(traceback.format_exc())
        # Return empty figures on error
        empty_fig = go.Figure().update_layout(title="Error loading data")
        return empty_fig, empty_fig, empty_fig, empty_fig, []

    return (
        figs.get("graph-gas", go.Figure()),
        figs.get("graph-wind", go.Figure()),
        figs.get("graph-solar", go.Figure()),
        figs.get("graph-hydro", go.Figure()),
        table_data,
    )


def _build_root_cause_view(plant_type, click_data, outlier_df):
    """Build root-cause view with proper explanations."""
    if not click_data or outlier_df is None or outlier_df.empty:
        return "", go.Figure()

    try:
        point = click_data.get("points", [{}])[0]
        ts_str = point.get("x")
        if ts_str is None:
            return "", go.Figure()

        ts = pd.to_datetime(ts_str)
        df = outlier_df.copy()
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        match = df[df["timestamp"] == ts]
        if match.empty:
            return "", go.Figure()

        row = match.iloc[-1]
        root_feature = row.get("root_cause_feature")
        contrib_json = row.get("feature_contributions")
        explanation = row.get("root_cause_explanation", "No explanation available")
        anomaly_score = row.get("anomaly_score")
        anomaly_shape = row.get("anomaly_shape", "irregular")
        shape_features_json = row.get("shape_features")

        if not contrib_json:
            text = f"{plant_type} anomaly at {ts_str} (no attribution available)"
            return text, go.Figure()

        contribs = json.loads(contrib_json)
        contrib_fig = go.Figure(
            [
                go.Bar(
                    x=list(contribs.keys()),
                    y=list(contribs.values()),
                    marker_color="orange",
                )
            ]
        )
        contrib_fig.update_layout(
            title="Feature Contribution Scores",
            yaxis_title="Normalized Contribution",
            height=250,
        )

        score_text = f"{anomaly_score:.3f}" if isinstance(anomaly_score, (int, float)) and np.isfinite(anomaly_score) else "N/A"
        
        # Shape badge with color
        shape_colors = {
            "spike": "warning",
            "dip": "info",
            "oscillation": "danger",
            "drift": "success",
            "irregular": "secondary",
        }
        shape_badge = dbc.Badge(
            anomaly_shape.upper(),
            color=shape_colors.get(anomaly_shape, "secondary"),
            className="ms-2",
        )
        
        text = html.Div(
            [
                html.H5(f"Root Cause Analysis", className="text-primary"),
                html.P([
                    html.Strong("Primary Feature: "), root_feature or "Unknown"
                ]),
                html.P([
                    html.Strong("Anomaly Score: "), score_text
                ]),
                html.P([
                    html.Strong("Anomaly Shape: "), shape_badge
                ]),
                html.P([
                    html.Strong("Explanation: "), explanation
                ]),
            ],
            className="p-3 border rounded bg-light",
        )
        return text, contrib_fig
    except Exception as exc:
        logging.error(f"Failed to build root cause view for {plant_type}: {exc}")
        return "", go.Figure()


@app.callback(
    Output("details-gas", "children"),
    Output("contrib-gas", "figure"),
    Output("contrib-gas", "style"),
    Input("graph-gas", "clickData"),
)
def update_gas_root_cause(click_data):
    with data_lock:
        outliers = data_store["Gas Plant"]["outliers"]
        text, fig = _build_root_cause_view("Gas Plant", click_data, outliers)
    if not text:
        return "", go.Figure(), {"height": "250px", "display": "none"}
    return text, fig, {"height": "250px", "display": "block"}


@app.callback(
    Output("details-wind", "children"),
    Output("contrib-wind", "figure"),
    Output("contrib-wind", "style"),
    Input("graph-wind", "clickData"),
)
def update_wind_root_cause(click_data):
    with data_lock:
        outliers = data_store["Wind Farm"]["outliers"]
        text, fig = _build_root_cause_view("Wind Farm", click_data, outliers)
    if not text:
        return "", go.Figure(), {"height": "250px", "display": "none"}
    return text, fig, {"height": "250px", "display": "block"}


@app.callback(
    Output("details-solar", "children"),
    Output("contrib-solar", "figure"),
    Output("contrib-solar", "style"),
    Input("graph-solar", "clickData"),
)
def update_solar_root_cause(click_data):
    with data_lock:
        outliers = data_store["Solar Farm"]["outliers"]
        text, fig = _build_root_cause_view("Solar Farm", click_data, outliers)
    if not text:
        return "", go.Figure(), {"height": "250px", "display": "none"}
    return text, fig, {"height": "250px", "display": "block"}


@app.callback(
    Output("details-hydro", "children"),
    Output("contrib-hydro", "figure"),
    Output("contrib-hydro", "style"),
    Input("graph-hydro", "clickData"),
)
def update_hydro_root_cause(click_data):
    with data_lock:
        outliers = data_store["Hydroelectric Plant"]["outliers"]
        text, fig = _build_root_cause_view("Hydroelectric Plant", click_data, outliers)
    if not text:
        return "", go.Figure(), {"height": "250px", "display": "none"}
    return text, fig, {"height": "250px", "display": "block"}


# Overview Dashboard callbacks
@app.callback(
    Output("overview-metrics", "figure"),
    Output("overview-anomaly-rate", "figure"),
    Output("overview-health-status", "figure"),
    Output("overview-severity-dist", "figure"),
    Input("tick", "n_intervals"),
    Input("main-tabs", "active_tab"),
)
def update_overview_dashboard(_, active_tab):
    """Update overview dashboard with aggregate metrics."""
    # Only update if this tab is active, otherwise return empty figures
    if active_tab != "tab-overview":
        empty_fig = go.Figure().update_layout(title="Switch to Overview Dashboard tab to view")
        return empty_fig, empty_fig, empty_fig, empty_fig
    
    with data_lock:
        metrics_data = []
        anomaly_rates = []
        health_status = []
        severity_data = []

        for plant_type in plant_types:
            # Limit data size for performance (use last 500 records)
            data_list = list(data_store[plant_type]["data"])
            df = pd.DataFrame(data_list[-500:]) if len(data_list) > 500 else pd.DataFrame(data_list)
            outliers = data_store[plant_type]["outliers"]

            if df.empty:
                continue

            # Compute metrics
            total_records = len(df)
            anomaly_count = len(outliers) if not outliers.empty else 0
            anomaly_rate = (anomaly_count / total_records * 100) if total_records > 0 else 0

            # Average power output
            avg_power = df["power_output"].mean() if "power_output" in df.columns else 0

            metrics_data.append({
                "plant": plant_type,
                "total_records": total_records,
                "anomaly_count": anomaly_count,
                "anomaly_rate": anomaly_rate,
                "avg_power": avg_power,
            })

            anomaly_rates.append({
                "plant": plant_type,
                "rate": anomaly_rate,
            })

            # Health status (based on anomaly rate)
            if anomaly_rate < 5:
                health = "Healthy"
                color = "green"
            elif anomaly_rate < 10:
                health = "Warning"
                color = "yellow"
            else:
                health = "Critical"
                color = "red"

            health_status.append({
                "plant": plant_type,
                "status": health,
                "color": color,
            })

            # Severity distribution
            if not outliers.empty and "anomaly_score" in outliers.columns:
                for score in outliers["anomaly_score"].dropna():
                    severity_data.append({
                        "plant": plant_type,
                        "score": float(score) if np.isfinite(score) else 0,
                    })

        # Metrics bar chart
        if metrics_data:
            metrics_df = pd.DataFrame(metrics_data)
            metrics_fig = make_subplots(
                rows=1, cols=3,
                subplot_titles=("Total Records", "Anomaly Count", "Average Power Output (MW)"),
            )
            metrics_fig.add_trace(
                go.Bar(x=metrics_df["plant"], y=metrics_df["total_records"], name="Records"),
                row=1, col=1,
            )
            metrics_fig.add_trace(
                go.Bar(x=metrics_df["plant"], y=metrics_df["anomaly_count"], name="Anomalies", marker_color="red"),
                row=1, col=2,
            )
            metrics_fig.add_trace(
                go.Bar(x=metrics_df["plant"], y=metrics_df["avg_power"], name="Power", marker_color="blue"),
                row=1, col=3,
            )
            metrics_fig.update_layout(height=300, showlegend=False, title_text="Plant Metrics Overview")
        else:
            metrics_fig = go.Figure().update_layout(title="Waiting for data...")

        # Anomaly rate pie chart
        if anomaly_rates:
            rates_df = pd.DataFrame(anomaly_rates)
            anomaly_rate_fig = go.Figure(
                data=[
                    go.Pie(
                        labels=rates_df["plant"],
                        values=rates_df["rate"],
                        hole=0.4,
                        marker_colors=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"],
                    )
                ]
            )
            anomaly_rate_fig.update_layout(title="Anomaly Rate by Plant (%)", height=300)
        else:
            anomaly_rate_fig = go.Figure().update_layout(title="Waiting for data...")

        # Health status
        if health_status:
            health_df = pd.DataFrame(health_status)
            colors_map = {"green": "#2ca02c", "yellow": "#ff7f0e", "red": "#d62728"}
            health_fig = go.Figure(
                data=[
                    go.Bar(
                        x=health_df["plant"],
                        y=[1] * len(health_df),
                        marker_color=[colors_map.get(c, "#888") for c in health_df["color"]],
                        text=health_df["status"],
                        textposition="inside",
                    )
                ]
            )
            health_fig.update_layout(
                title="Plant Health Status",
                yaxis_title="",
                yaxis=dict(showticklabels=False),
                height=300,
            )
        else:
            health_fig = go.Figure().update_layout(title="Waiting for data...")

        # Severity distribution
        if severity_data:
            severity_df = pd.DataFrame(severity_data)
            severity_fig = go.Figure()
            for plant in plant_types:
                plant_data = severity_df[severity_df["plant"] == plant]
                if not plant_data.empty:
                    severity_fig.add_trace(
                        go.Histogram(
                            x=plant_data["score"],
                            name=plant,
                            opacity=0.7,
                            nbinsx=20,
                        )
                    )
            severity_fig.update_layout(
                title="Anomaly Severity Distribution",
                xaxis_title="Anomaly Score",
                yaxis_title="Frequency",
                barmode="overlay",
                height=300,
            )
        else:
            severity_fig = go.Figure().update_layout(title="Waiting for data...")

    return metrics_fig, anomaly_rate_fig, health_fig, severity_fig


# Comparison Dashboard callbacks
@app.callback(
    Output("comparison-power", "figure"),
    Output("comparison-anomalies", "figure"),
    Output("comparison-correlation", "figure"),
    Input("tick", "n_intervals"),
    Input("main-tabs", "active_tab"),
)
def update_comparison_dashboard(_, active_tab):
    """Update comparison dashboard."""
    # Only update if this tab is active, otherwise return empty figures
    if active_tab != "tab-comparison":
        empty_fig = go.Figure().update_layout(title="Switch to Comparison Dashboard tab to view")
        return empty_fig, empty_fig, empty_fig
    """Update comparison dashboard."""
    with data_lock:
        power_data = []
        anomaly_comparison = []

        for plant_type in plant_types:
            # Limit data size for performance (use last 200 records)
            data_list = list(data_store[plant_type]["data"])
            df = pd.DataFrame(data_list[-200:]) if len(data_list) > 200 else pd.DataFrame(data_list)
            outliers = data_store[plant_type]["outliers"]

            if df.empty:
                continue

            # Power output comparison
            if "power_output" in df.columns:
                for _, row in df.tail(100).iterrows():
                    power_data.append({
                        "timestamp": row["timestamp"],
                        "plant": plant_type,
                        "power": row["power_output"],
                    })

            # Anomaly comparison
            anomaly_count = len(outliers) if not outliers.empty else 0
            anomaly_comparison.append({
                "plant": plant_type,
                "count": anomaly_count,
            })

        # Power output comparison over time
        if power_data:
            power_df = pd.DataFrame(power_data)
            power_fig = go.Figure()
            for plant in plant_types:
                plant_data = power_df[power_df["plant"] == plant]
                if not plant_data.empty:
                    power_fig.add_trace(
                        go.Scatter(
                            x=plant_data["timestamp"],
                            y=plant_data["power"],
                            mode="lines",
                            name=plant,
                        )
                    )
            power_fig.update_layout(
                title="Power Output Comparison Across Plants",
                xaxis_title="Time",
                yaxis_title="Power Output (MW)",
                height=400,
            )
        else:
            power_fig = go.Figure().update_layout(title="Waiting for data...")

        # Anomaly count comparison
        if anomaly_comparison:
            comp_df = pd.DataFrame(anomaly_comparison)
            comp_fig = go.Figure(
                data=[
                    go.Bar(
                        x=comp_df["plant"],
                        y=comp_df["count"],
                        marker_color=["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728"],
                    )
                ]
            )
            comp_fig.update_layout(
                title="Anomaly Count Comparison",
                xaxis_title="Plant Type",
                yaxis_title="Number of Anomalies",
                height=300,
            )
        else:
            comp_fig = go.Figure().update_layout(title="Waiting for data...")

        # Correlation heatmap (if we have enough data)
        correlation_fig = go.Figure()
        try:
            all_data = []
            for plant_type in plant_types:
                # Limit data size for performance
                data_list = list(data_store[plant_type]["data"])
                df = pd.DataFrame(data_list[-100:]) if len(data_list) > 100 else pd.DataFrame(data_list)
                if not df.empty and "power_output" in df.columns:
                    all_data.append(df[["power_output", "demand"]].tail(50))
            
            if all_data:
                combined_df = pd.concat(all_data, ignore_index=True)
                corr_matrix = combined_df.corr()
                correlation_fig = go.Figure(
                    data=go.Heatmap(
                        z=corr_matrix.values,
                        x=corr_matrix.columns,
                        y=corr_matrix.columns,
                        colorscale="RdBu",
                        zmid=0,
                        text=corr_matrix.values,
                        texttemplate="%{text:.2f}",
                        textfont={"size": 12},
                    )
                )
                correlation_fig.update_layout(
                    title="Feature Correlation Heatmap",
                    height=300,
                )
            else:
                correlation_fig = go.Figure().update_layout(title="Waiting for data...")
        except Exception as e:
            logging.error(f"Correlation computation failed: {e}")
            correlation_fig = go.Figure().update_layout(title="Waiting for data...")

    return power_fig, comp_fig, correlation_fig


# Trends Dashboard callbacks
@app.callback(
    Output("trends-anomaly-timeline", "figure"),
    Output("trends-hourly-pattern", "figure"),
    Output("trends-anomaly-frequency", "figure"),
    Input("tick", "n_intervals"),
    Input("main-tabs", "active_tab"),
)
def update_trends_dashboard(_, active_tab):
    """Update trends dashboard."""
    # Only update if this tab is active, otherwise return empty figures
    if active_tab != "tab-trends":
        empty_fig = go.Figure().update_layout(title="Switch to Trends Dashboard tab to view")
        return empty_fig, empty_fig, empty_fig
    """Update trends dashboard."""
    with data_lock:
        timeline_data = []
        hourly_data = {h: {p: 0 for p in plant_types} for h in range(24)}

        for plant_type in plant_types:
            outliers = data_store[plant_type]["outliers"]

            if not outliers.empty:
                for _, row in outliers.iterrows():
                    ts = pd.to_datetime(row["timestamp"])
                    timeline_data.append({
                        "timestamp": ts,
                        "plant": plant_type,
                        "score": row.get("anomaly_score", 0),
                    })
                    # Extract hour
                    hour = ts.hour
                    hourly_data[hour][plant_type] += 1

        # Anomaly timeline
        if timeline_data:
            timeline_df = pd.DataFrame(timeline_data)
            timeline_fig = go.Figure()
            for plant in plant_types:
                plant_data = timeline_df[timeline_df["plant"] == plant]
                if not plant_data.empty:
                    timeline_fig.add_trace(
                        go.Scatter(
                            x=plant_data["timestamp"],
                            y=plant_data["score"],
                            mode="markers+lines",
                            name=plant,
                            marker=dict(size=8),
                        )
                    )
            timeline_fig.update_layout(
                title="Anomaly Timeline - Score Over Time",
                xaxis_title="Time",
                yaxis_title="Anomaly Score",
                height=400,
            )
        else:
            timeline_fig = go.Figure().update_layout(title="Waiting for data...")

        # Hourly pattern
        hourly_fig = go.Figure()
        for plant in plant_types:
            hourly_fig.add_trace(
                go.Bar(
                    x=list(range(24)),
                    y=[hourly_data[h][plant] for h in range(24)],
                    name=plant,
                    opacity=0.7,
                )
            )
        hourly_fig.update_layout(
            title="Anomaly Frequency by Hour of Day",
            xaxis_title="Hour",
            yaxis_title="Anomaly Count",
            barmode="group",
            height=300,
        )

        # Anomaly frequency (rolling window)
        if timeline_data:
            timeline_df = pd.DataFrame(timeline_data)
            timeline_df = timeline_df.sort_values("timestamp")
            timeline_df["time_bin"] = pd.cut(
                pd.to_numeric(timeline_df["timestamp"]),
                bins=10,
                labels=False,
            )
            freq_data = timeline_df.groupby(["time_bin", "plant"]).size().reset_index(name="count")
            
            freq_fig = go.Figure()
            for plant in plant_types:
                plant_data = freq_data[freq_data["plant"] == plant]
                if not plant_data.empty:
                    freq_fig.add_trace(
                        go.Scatter(
                            x=plant_data["time_bin"],
                            y=plant_data["count"],
                            mode="lines+markers",
                            name=plant,
                        )
                    )
            freq_fig.update_layout(
                title="Anomaly Frequency Trend (Time Windows)",
                xaxis_title="Time Window",
                yaxis_title="Anomaly Count",
                height=300,
            )
        else:
            freq_fig = go.Figure().update_layout(title="Waiting for data...")

    return timeline_fig, hourly_fig, freq_fig


# Shape Analysis Dashboard callbacks
@app.callback(
    Output("shape-distribution", "figure"),
    Output("shape-by-plant", "figure"),
    Output("shape-features", "figure"),
    Input("tick", "n_intervals"),
    Input("main-tabs", "active_tab"),
)
def update_shape_dashboard(_, active_tab):
    """Update shape analysis dashboard with shape distribution and feature analysis."""
    # Only update if this tab is active, otherwise return empty figures
    if active_tab != "tab-shapes":
        empty_fig = go.Figure().update_layout(title="Switch to Shape Analysis tab to view")
        return empty_fig, empty_fig, empty_fig
    """Update shape analysis dashboard with shape distribution and feature analysis."""
    with data_lock:
        # Collect all anomalies with shapes
        all_shapes = []
        shape_by_plant = {p: {} for p in plant_types}
        
        for plant_type in plant_types:
            outliers = data_store[plant_type]["outliers"]
            if not outliers.empty and "anomaly_shape" in outliers.columns:
                for shape in outliers["anomaly_shape"].dropna():
                    all_shapes.append(shape)
                    shape_by_plant[plant_type][shape] = shape_by_plant[plant_type].get(shape, 0) + 1
        
        # Shape distribution pie chart
        if all_shapes:
            shape_counts = pd.Series(all_shapes).value_counts()
            shape_colors_map = {
                "spike": "#ffeb3b",
                "dip": "#2196f3",
                "oscillation": "#9c27b0",
                "drift": "#4caf50",
                "irregular": "#f44336",
            }
            dist_fig = go.Figure(
                data=[
                    go.Pie(
                        labels=shape_counts.index,
                        values=shape_counts.values,
                        hole=0.4,
                        marker_colors=[shape_colors_map.get(s, "#888") for s in shape_counts.index],
                    )
                ]
            )
            dist_fig.update_layout(
                title="Overall Anomaly Shape Distribution",
                height=300,
            )
        else:
            dist_fig = go.Figure().update_layout(
                title="Waiting for anomalies with shape classification...",
                height=300,
            )
        
        # Shape by plant stacked bar
        if any(shape_by_plant[p] for p in plant_types):
            shape_by_plant_fig = go.Figure()
            shape_types = ["spike", "dip", "oscillation", "drift", "irregular"]
            for shape in shape_types:
                shape_by_plant_fig.add_trace(
                    go.Bar(
                        x=plant_types,
                        y=[shape_by_plant[p].get(shape, 0) for p in plant_types],
                        name=shape.capitalize(),
                        marker_color=shape_colors_map.get(shape, "#888"),
                    )
                )
            shape_by_plant_fig.update_layout(
                title="Anomaly Shapes by Plant Type",
                xaxis_title="Plant Type",
                yaxis_title="Count",
                barmode="stack",
                height=300,
            )
        else:
            shape_by_plant_fig = go.Figure().update_layout(
                title="Waiting for anomalies...",
                height=300,
            )
        
        # Shape features analysis
        feature_data = []
        for plant_type in plant_types:
            outliers = data_store[plant_type]["outliers"]
            if not outliers.empty and "shape_features" in outliers.columns:
                for _, row in outliers.iterrows():
                    shape_feats_json = row.get("shape_features")
                    if shape_feats_json:
                        try:
                            feats = json.loads(shape_feats_json)
                            feats["plant"] = plant_type
                            feats["shape"] = row.get("anomaly_shape", "irregular")
                            feature_data.append(feats)
                        except:
                            pass
        
        if feature_data:
            feat_df = pd.DataFrame(feature_data)
            features_fig = make_subplots(
                rows=2, cols=2,
                subplot_titles=("Max Deviation", "Slope Before vs After", "Variance", "Sign Changes"),
            )
            
            # Max deviation by shape
            for shape in feat_df["shape"].unique():
                shape_data = feat_df[feat_df["shape"] == shape]
                features_fig.add_trace(
                    go.Box(y=shape_data["max_deviation"], name=shape),
                    row=1, col=1,
                )
            
            # Slope before vs after
            for shape in feat_df["shape"].unique():
                shape_data = feat_df[feat_df["shape"] == shape]
                features_fig.add_trace(
                    go.Scatter(
                        x=shape_data["slope_before"],
                        y=shape_data["slope_after"],
                        mode="markers",
                        name=shape,
                    ),
                    row=1, col=2,
                )
            
            # Variance
            for shape in feat_df["shape"].unique():
                shape_data = feat_df[feat_df["shape"] == shape]
                features_fig.add_trace(
                    go.Box(y=shape_data["variance"], name=shape),
                    row=2, col=1,
                )
            
            # Sign changes
            for shape in feat_df["shape"].unique():
                shape_data = feat_df[feat_df["shape"] == shape]
                features_fig.add_trace(
                    go.Box(y=shape_data["sign_changes"], name=shape),
                    row=2, col=2,
                )
            
            features_fig.update_layout(height=600, showlegend=True, title_text="Shape Feature Analysis")
        else:
            features_fig = go.Figure().update_layout(
                title="Waiting for shape features...",
                height=300,
            )
    
    return dist_fig, shape_by_plant_fig, features_fig


# --------------------------------------------------
# Main
# --------------------------------------------------
if __name__ == "__main__":
    threading.Thread(target=kafka_consumer_thread, daemon=True).start()
    threading.Thread(target=perform_outlier_detection, daemon=True).start()

    app.run(host="0.0.0.0", port=8050, debug=False)
