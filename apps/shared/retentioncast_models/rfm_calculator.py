"""BG/NBD model calculator for customer lifetime value predictions."""

import numpy as np
from scipy.special import expit


class RFMCalculator:
    """Calculator for BG/NBD model probability calculations."""

    def __init__(self, r: float, alpha: float, a: float, b: float, beta: float = None):
        """
        Initialize the RFM calculator with BG/NBD model parameters.

        Parameters
        ----------
        r : float
            Shape parameter of the gamma distribution for purchase rate.
        alpha : float
            Scale parameter of the gamma distribution for purchase rate.
        a : float
            Shape parameter of the beta distribution for dropout probability.
        b : float
            Shape parameter of the beta distribution for dropout probability.
        beta : float, optional
            Alternative name for b parameter (for backward compatibility).
        """
        self.r = r
        self.alpha = alpha
        self.a = a
        self.b = beta if beta is not None else b

    def conditional_probability_alive(
        self, frequency: float, recency: float, T: float
    ) -> float:
        """
        Compute conditional probability that a customer is alive at age T.

        Parameters
        ----------
        frequency : int or float
            Historical frequency of customer transactions.
        recency : int or float
            Historical recency of customer's last transaction.
        T : int or float
            Age of the customer (time since first purchase).

        Returns
        -------
        float
            Probability that customer is alive at age T.
        """
        if frequency == 0:
            return 1.0

        log_div = (self.r + frequency) * np.log(
            (self.alpha + T) / (self.alpha + recency)
        ) + np.log(self.a / (self.b + np.maximum(frequency, 1) - 1))

        return np.atleast_1d(expit(-log_div))[0]

    def find_age_below_probability(
        self,
        frequency: float,
        recency: float,
        target_probability: float = 0.7,
        max_age: float = 1000,
        tolerance: float = 1e-6,
    ) -> float:
        """
        Find the age at which the conditional probability of being alive
        falls below the target probability.

        Parameters
        ----------
        frequency : int or float
            Historical frequency of customer transactions.
        recency : int or float
            Historical recency of customer's last transaction.
        target_probability : float, optional (default=0.7)
            Probability threshold to find age for.
        max_age : int or float, optional (default=1000)
            Maximum age to search up to.
        tolerance : float, optional (default=1e-6)
            Precision for probability calculation.

        Returns
        -------
        float or None
            Age at which probability falls below target probability,
            or None if max_age is reached.
        """
        # Binary search to find the age
        left, right = recency, max_age
        while right - left > tolerance:
            mid = (left + right) / 2
            prob = self.conditional_probability_alive(frequency, recency, mid)

            if prob > target_probability:
                left = mid
            else:
                right = mid

        return right if right < max_age else None
