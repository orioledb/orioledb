CFLAGS ?= -O2 -g -Wall -Wextra -Wno-unused-parameter -Wno-format-truncation

all: libundofs.so undofs-rollback

libundofs.so: undofs.c undofs.h
	$(CC) $(CFLAGS) -fPIC -shared -o $@ undofs.c -ldl

undofs-rollback: undofs-rollback.c undofs.h
	$(CC) $(CFLAGS) -o $@ undofs-rollback.c

clean:
	rm -f libundofs.so undofs-rollback
