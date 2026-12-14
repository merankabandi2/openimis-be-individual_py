"""Individuals without a group follow the user's location filter, including an empty one."""
from unittest import mock

from django.core.cache import cache
from django.db.models import Q
from django.test import TestCase, override_settings

from core.test_helpers import create_right_only_user
from individual.models import Individual
from location.models import Location
from location.test_helpers import create_basic_test_locations

SEARCH = ["gql_individual_search_perms"]


@override_settings(ROW_SECURITY=True)
class IndividualLocationScopeTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        create_basic_test_locations()
        cls.district_user = create_right_only_user("scope_district", SEARCH, district_codes=["R1D1"])
        cls.inside = cls._individual("Inside", "R1D1M1V1")
        cls.outside = cls._individual("Outside", "R2D1M1V1")

    @classmethod
    def _individual(cls, first_name, village_code):
        village = Location.objects.get(code=village_code, validity_to__isnull=True)
        individual = Individual(first_name=first_name, last_name="Scope", dob="1990-01-01", location=village)
        individual.save(user=cls.district_user)
        return individual

    def setUp(self):
        cache.clear()

    def _visible(self, user):
        ids = [self.inside.id, self.outside.id]
        return set(Individual.get_queryset(Individual.objects.filter(id__in=ids), user).values_list("id", flat=True))

    def test_district_user_sees_ungrouped_individual_of_its_district_only(self):
        self.assertEqual(self._visible(self.district_user), {self.inside.id})

    def test_empty_location_filter_shows_every_ungrouped_individual(self):
        with mock.patch(
            "individual.models.LocationManager.build_user_location_filter_query",
            return_value=Q(),
        ):
            self.assertEqual(self._visible(self.district_user), {self.inside.id, self.outside.id})
