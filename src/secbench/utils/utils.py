"""
SecBench Utility Functions

This module provides utility functions for data processing and system monitoring
within the SecBench performance benchmarking engine.

Key Functions:
    current_milli_time: High-precision timestamp generation
    moving_average: Statistical smoothing for timeseries data
    call_attr_safe: Safe object attribute access with fallback handling
    add_dict_values: Dictionary arithmetic operations
    ionice_to_dict: System process priority data conversion
"""

import time
import numpy as np

# https://stackoverflow.com/a/5998359
current_milli_time = lambda: int(round(time.time() * 1000))

def moving_average(data, window_size):
    """
    Calculate moving average of a data series for smoothing noisy timeseries.

    Returns:
        list: Smoothed data series with same length as input
    """
    weights = np.ones(window_size) / window_size
    return np.convolve(data, weights, mode='same').tolist()

def get_dict_safe(obj):
    """
    Check if an object is a dictionary and return it
    otherwise convert it in dict and return it.
    
    Args:
        obj: object to check
    return:
        dict: the object as a dictionary
    """
    if isinstance(obj, dict):
        return obj
    else:
        return obj._asdict()

def call_attr_safe(obj, attr_name, default=None, as_dict=False):
    """
    Safely access and call a callable attribute of an object.

    Args:
        obj: The object to access the attribute from
        attr_name (str): The name of the attribute to access
        default: The value to return if the attribute doesn't exist or is not callable 
            or calling fails (default: None)

    Returns:
        The result of calling the attribute if successful, otherwise returns the default value

    Example:
        >>> class Test:
        ...     def method(self):
        ...         return "success"
        >>> obj = Test()
        >>> call_attr_safe(obj, "method")
        'success'
        >>> call_attr_safe(obj, "nonexistent")
        None
    """
    try:
        attr = getattr(obj, attr_name)
        if callable(attr):
            if as_dict:
                return attr()._asdict()
            return attr()
        return default
    except Exception:
        return default

def add_dict_values(dict1, dict2):
    """
    Returns a new dictionary with summed values from two dictionaries with the same keys.

    Args:
        dict1 (dict): The first dictionary.
        dict2 (dict): The second dictionary.

    Raises:
        ValueError: If the dictionaries do not have the same keys.

    Returns:
        dict: A new dictionary with the summed values.
    """
    if dict1.keys() != dict2.keys():
        raise ValueError("Dictionaries do not have the same keys")

    summed_dict = {key: dict1[key] + dict2[key] for key in dict1}

    return summed_dict

def remove_dict_keys(d, keys):
    """
    Removes specified keys from a dictionary.

    Args:
        d (dict): The dictionary to modify.
        keys (list): A list of keys to remove.

    Returns:
        dict: The modified dictionary with specified keys removed.
    """
    for key in keys:
        d.pop(key, None)
    return d


def ionice_to_dict(io_dict):
    """
    Convert a psutil.ionice object to a dictionary.
    Args:
        io_dict: A psutil.ionice named tuple with attributes 'ioclass' and 'value'.
                 For example: psutil.ionice(ioclass=<IOPriority.IOPRIO_CLASS_RT: 1>, value=7)
    Returns:
        dict: A dictionary containing the IO priority class and its value:
              {'ioclass': int, 'value': int}
    """
    if io_dict is not None:
        return {'ioclass': int(getattr(io_dict, 'ioclass')), 'value': getattr(io_dict, 'value')}
    else:
        return io_dict
