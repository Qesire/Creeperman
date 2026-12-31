def acceptance(*ids):
    def decorate(test):
        test.acceptance_ids = tuple(ids)
        return test

    return decorate
