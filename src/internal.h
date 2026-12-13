/* Library-internal helpers shared between source files. */
#ifndef INDIMQ_INTERNAL_H
#define INDIMQ_INTERNAL_H

#include "indimq/indimq.h"

/* The client's (recursive) lock, so helpers built on the client can make a
 * sequence of operations atomic. */
indimq_lock *indimq__client_lock(indimq_client *c);

#endif
