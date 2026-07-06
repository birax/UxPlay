/**
 * Copyright (c) 2024 fduncanh
 * All Rights Reserved.
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 2.1 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Lesser General Public License for more details.
 *
 */

// it should only start and stop the media_data_store that handles all HLS transactions, without
// otherwise participating in them.  

#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <stdbool.h>
#include <assert.h>
#include <pthread.h>
#include <time.h>

#include "raop.h"
#include "airplay_video.h"

/* How often (seconds) a live (no #EXT-X-ENDLIST) media playlist gets a fresh
   on-demand refetch while actively being served -- see get_media_playlist. Roughly
   matches the ~5s segment duration these YouTube live playlists have been observed
   to use; refreshing at that cadence keeps up with newly-available segments without
   hammering the relay. */
#define MEDIA_PLAYLIST_REFRESH_SECS 5

typedef enum playlist_type_e {
    NONE,
    VOD,
    EVENT
} playlist_type_t;

struct media_item_s {
    char *uri;
    char *playlist;
    int num;
    int count;
    float duration;
    bool endlist;
    playlist_type_t playlist_type;
    int hls_version;
    int media_sequence;
    /* true while an on-demand refetch (triggered by http_handler_hls after a cache
       miss, or a stale-for-live-content check, below) is in flight for this slot, so
       a second concurrent miss for the same URI doesn't fire a duplicate
       fcup_request. */
    bool fetch_pending;
    /* wall-clock time this slot's playlist was last (re)stored. A VOD playlist is
       fetched once and never goes stale; a live one keeps rolling forward and needs
       periodic refreshing or ExoPlayer eventually calls it "stuck" (unchanging for
       too long) -- see get_media_playlist. */
    time_t last_fetched;
};

struct airplay_video_s {
    raop_t *raop;
    char *apple_session_id;
    char *playback_uuid;
    char *uri_prefix;
    char *local_uri_prefix;
    char *playback_location;
    char *language_name;
    char *language_code;
    const char *lang;
    int next_uri;
    int FCUP_RequestID;
    float start_position_seconds;
    float resume_position_seconds;
    playback_info_t *playback_info;
    char *master_playlist;
    media_item_t *media_data_store;
    int num_uri;
    /* a live stream's master playlist gets re-fetched periodically (to discover new
       segments), which destroys and recreates the whole media_data_store below --
       concurrently with another connection's thread mid-read of the old one (via
       get_media_playlist) that was a genuine use-after-free crash. Guards every
       access to media_data_store/num_uri. */
    pthread_mutex_t media_data_store_lock;
    /* true once on_video_play has fired for the current media_data_store generation.
       Before that point, media playlist /action responses are matched to a slot by
       strict FIFO position (the original, unchanged behavior -- exact URL matching
       is unreliable here, the client's reported URL doesn't always match ours
       byte-for-byte). After that point, any further media playlist response must be
       an on-demand refetch (see http_handler_hls / get_media_playlist), which can
       arrive out of order, so those are matched by URL instead. */
    bool initial_fetch_complete;
};

//  initialize airplay_video service.
airplay_video_t *airplay_video_init(raop_t *raop, unsigned short http_port, const char *lang) {
    char uri[] = "http://localhost:";
    char port[6] = { '\0' };
    assert(raop);

    /* calloc guarantees that the 36-character strings apple_session_id and 
       playback_uuid are null-terminated */
    airplay_video_t *airplay_video =  (airplay_video_t *) calloc(1, sizeof(airplay_video_t));

    if (!airplay_video) {
        return NULL;
    }

    airplay_video->lang = lang;
     /* create local_uri_prefix string */
    snprintf(port, sizeof(port), "%u", http_port);
    size_t len = strlen(uri) + strlen(port);
    airplay_video->local_uri_prefix = (char *) calloc (len + 1, sizeof(char));
    strcat(airplay_video->local_uri_prefix, uri);
    strcat(airplay_video->local_uri_prefix, port);

    airplay_video->raop = raop;
    airplay_video->FCUP_RequestID = 0;
    airplay_video->apple_session_id = NULL;
    airplay_video->start_position_seconds = 0.0f;
    airplay_video->playback_uuid = NULL;
    airplay_video->uri_prefix = NULL;
    airplay_video->playback_location = NULL;
    airplay_video->language_code = NULL;
    airplay_video->language_name = NULL;
    airplay_video->media_data_store = NULL;
    airplay_video->master_playlist = NULL;
    airplay_video->num_uri = 0;
    pthread_mutex_init(&airplay_video->media_data_store_lock, NULL);
    airplay_video->next_uri = 0;
    return airplay_video;
}

// destroy the airplay_video service
void
airplay_video_destroy(airplay_video_t *airplay_video) {
    if (airplay_video->apple_session_id) {
        free(airplay_video->apple_session_id);
    }
    if (airplay_video->playback_uuid) {
        free(airplay_video->playback_uuid);
    }
    if (airplay_video->uri_prefix) {
        free(airplay_video->uri_prefix);
    }
    if (airplay_video->local_uri_prefix) {
        free(airplay_video->local_uri_prefix);
    }
    if (airplay_video->playback_location) {
        free(airplay_video->playback_location);
    }
    if (airplay_video->language_name) {
        free(airplay_video->language_name);
    }
    if (airplay_video->language_code) {
       free(airplay_video->language_code);
    }
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    if (airplay_video->media_data_store) {
        destroy_media_data_store(airplay_video);
    }
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
    pthread_mutex_destroy(&airplay_video->media_data_store_lock);
    if (airplay_video->master_playlist){
        free (airplay_video->master_playlist);
    }
    free (airplay_video);
    airplay_video = NULL;
}

void set_apple_session_id(airplay_video_t *airplay_video, const char * apple_session_id, size_t len) {
    assert(apple_session_id && len == 36);
    char *str = (char *) calloc(len + 1, sizeof(char));
    if (!str) {
        printf("Memory allocation failed (str)\n");
        exit(1);
    }
    strncpy(str, apple_session_id, len);
    if (airplay_video->apple_session_id) {
        free(airplay_video->apple_session_id);
    }
    airplay_video->apple_session_id = str;
    str = NULL;
}

void set_playback_uuid(airplay_video_t *airplay_video, const char *playback_uuid, size_t len) {
    assert(playback_uuid && len == 36);
    char *str = (char *) calloc(len + 1, sizeof(char));
    if (!str) {
        printf("Memory allocation failed (str)\n");
        exit(1);
    }
    strncpy(str, playback_uuid, len);
    if (airplay_video->playback_uuid) {
        free(airplay_video->playback_uuid);
    }
    airplay_video->playback_uuid = str;
    str = NULL;
}

void set_uri_prefix(airplay_video_t *airplay_video, const char *uri_prefix, size_t len) {
    assert(uri_prefix && len );
    char *str = (char *) calloc(len + 1, sizeof(char));
    if (!str) {
        printf("Memory allocation failed (str)\n");
        exit(1);
    }
    strncpy(str, uri_prefix, len);
    if (airplay_video->uri_prefix) {
        free(airplay_video->uri_prefix);
    }
    airplay_video->uri_prefix = str;
    str = NULL;
}

void set_playback_location(airplay_video_t *airplay_video, const char *location, size_t len) {
    assert(location && len );
    char *str = (char *) calloc(len + 1, sizeof(char));
    if (!str) {
        printf("Memory allocation failed (str)\n");
        exit(1);
    }
    strncpy(str, location, len);
    if (airplay_video->playback_location) {
        free(airplay_video->playback_location);
    }
    airplay_video->playback_location = str;
    str = NULL;
}

void set_language_name(airplay_video_t *airplay_video, const char *language_name, size_t len) {
    assert(language_name && len );
    char *str = (char *) calloc(len + 1, sizeof(char));
    if (!str) {
        printf("Memory allocation failed (str)\n");
        exit(1);
    }
    strncpy(str, language_name, len);
    if (airplay_video->language_name) {
        free(airplay_video->language_name);
    }
    airplay_video->language_name = str;
    str = NULL;
}

void set_language_code(airplay_video_t *airplay_video, const char *language_code, size_t len) {
    assert(language_code && len );
    char *str = (char *) calloc(len + 1, sizeof(char));
    if (!str) {
        printf("Memory allocation failed (str)\n");
        exit(1);
    }
    strncpy(str, language_code, len);
    if (airplay_video->language_code) {
        free(airplay_video->language_code);
    }
    airplay_video->language_code = str;
    str = NULL;
}


const char *get_apple_session_id(airplay_video_t *airplay_video) {
    if (!airplay_video || !airplay_video->apple_session_id) {
        return NULL;
    }
    return airplay_video->apple_session_id;
}

float get_duration(airplay_video_t *airplay_video) {
    if (!airplay_video || !airplay_video->media_data_store || !airplay_video->media_data_store->duration) {
        return 0.0f;
    }
    return airplay_video->media_data_store->duration;
}

float get_start_position_seconds(airplay_video_t *airplay_video) {
    return airplay_video->start_position_seconds;
}

float get_resume_position_seconds(airplay_video_t *airplay_video) {
    return airplay_video->resume_position_seconds;
}

void set_start_position_seconds(airplay_video_t *airplay_video, float start_position_seconds) {
    airplay_video->start_position_seconds = start_position_seconds;
}

void set_resume_position_seconds(airplay_video_t *airplay_video, float resume_position_seconds) {
    airplay_video->resume_position_seconds = resume_position_seconds;
}

const char *get_playback_uuid(airplay_video_t *airplay_video) {
    return (const char *) (!airplay_video ? NULL : airplay_video->playback_uuid); 
}

const char *get_playback_location(airplay_video_t *airplay_video) {
    return (const char *) (!airplay_video ? NULL : airplay_video->playback_location); 
}

const char *get_uri_prefix(airplay_video_t *airplay_video) {
    return (const char *) airplay_video->uri_prefix;
}

const char *get_language_name(airplay_video_t *airplay_video) {
    return (const char *)airplay_video->language_name;
}

const char *get_language_code(airplay_video_t *airplay_video) {
    return (const char *) airplay_video->language_code;
}

char *get_uri_local_prefix(airplay_video_t *airplay_video) {
    return airplay_video->local_uri_prefix;
}

int get_next_FCUP_RequestID(airplay_video_t *airplay_video) {    
    return ++(airplay_video->FCUP_RequestID);
}

void  set_next_media_uri_id(airplay_video_t *airplay_video, int num) {
    airplay_video->next_uri = num;
}

int get_next_media_uri_id(airplay_video_t *airplay_video) {
    return airplay_video->next_uri;
}

void store_master_playlist(airplay_video_t *airplay_video, char *master_playlist) {
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    if (airplay_video->master_playlist) {
        free (airplay_video->master_playlist);
    }
    airplay_video->master_playlist = master_playlist;
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
}

typedef struct language_s {
    const char *start;
    int len;
    bool is_default;
    char code[6];
    char *name;
} language_t;

language_t* master_playlist_process_language(const char * data, int *slices, int *language_count) {
    *language_count = 0;
    const char *ptr = data;
    int count = 0, count1 = 0;
    while (ptr) {
        ptr = strstr(ptr,"#EXT-X-MEDIA:URI=");
        if(!ptr) {
            break;
        }
        ptr = strstr(ptr, "LANGUAGE=");
        if(!ptr) {
            break;
        }
        ptr = strstr(ptr,"YT-EXT-AUDIO-CONTENT-ID=");
        if(!ptr) {
            break;
        }
        count++;
    }
    if (count == 0) {
        return NULL;
    }
    language_t *languages = (language_t *) calloc(count + 2, sizeof(language_t));
    size_t length = 0;
    ptr = data;
    for (int i = 1; i <= count; i++) {
        const char *end;
        int len_name;
        if (!(ptr = strstr(ptr, "#EXT-X-MEDIA"))) {
            break;
        }
        if (i == 1) {
            length = (int) (ptr - data);
            languages[0].start = data;
            languages[0].len = length;
            *languages[0].code = '\0';
            languages[0].name = NULL;
        }
        languages[i].start = ptr;

	    if (!(ptr = strstr(ptr, "DEFAULT="))) {
            break;
        }
	    ptr += strlen("DEFAULT=");
	    languages[i].is_default = !strncmp(ptr, "YES", strlen("YES"));
	    if (!(ptr = strstr(ptr, "NAME="))) {
            break;
        }
	    ptr += strlen("NAME=");
	    end = strchr(++ptr,'"');
	    if (!end) {
            break;
        }
	    len_name = end - ptr;
	    languages[i].name = (char *) calloc(len_name + 1, sizeof(char));
	    memcpy(languages[i].name, ptr, len_name *sizeof(char));
	    if (!(ptr = strstr(ptr, "LANGUAGE="))) {
            break;
        }
        if (!(ptr = strchr(ptr,'"'))) {
            break;
        }
        if (!(end = strchr(++ptr,'"'))) {
            break;
        }
        strncpy(languages[i].code, ptr, end - ptr);
        if (!(ptr = strchr(ptr,'\n'))) {
            break;
        }
        count1++;
        languages[i].len = (int) (ptr + 1 - languages[i].start);
	    length += languages[i].len;
    }
    assert (count1 == count);
    
    languages[count + 1].start = ++ptr;
    languages[count + 1].len = strlen(ptr);
    *languages[count + 1].code = '\0';
    languages[count + 1].name = NULL;

    length += languages[count + 1].len;
    assert(length == strlen(data));
    *slices = count + 2;

    int copies = 0;
    for (int i = 1; i < count; i++) {
        if (!strcmp(languages[i].code, languages[1].code)) {
            copies++;
        }
     }

    *language_count = count/copies;
    assert(count == *language_count * copies);

    /* verify expected structure of language choice information */
    for (int i = 1; i <= count; i++) {
  	int j = i - *language_count;
        if (j > 0) {
            assert (!strcmp(languages[i].code, languages[j].code));
        }
    }
    return languages;
}

char * select_master_playlist_language(airplay_video_t *airplay_video, char *master_playlist) {
    int language_count, slices;  
    language_t *languages;
    assert(master_playlist);
    if (!(languages = master_playlist_process_language(master_playlist,
                                                       &slices, &language_count))) {
        return master_playlist;
    }

    /* audio is offered in multiple languages */ 

    char *code = NULL;
    char *name = NULL;

    assert(airplay_video);
    printf("%d available languages:\n\n", language_count);
    int i_default = -1;
    
    const char *language_name = get_language_name(airplay_video);
    for (int i = 1; i <= language_count; i ++) {
        if (language_name) {
            if (!strcmp(language_name, languages[i].name)) {
                i_default = i;
            }
        } else if (languages[i].is_default) {
            i_default = i;
        }
        printf("%2d %-5.5s \"%s\" %s\n",i, languages[i].code, languages[i].name, (languages[i].is_default ? "(DEFAULT)" : ""));
    }
    printf("\n");
    assert(i_default >= 0);

    const char *ptrc = airplay_video->lang;;
    code = NULL;
    name = NULL;
    while (ptrc){
        for (int i = 1; i <= language_count; i++) {
            if (!strncmp(languages[i].code, ptrc, 2)) {
                code = languages[i].code;
                name = languages[i].name;
                printf("language choice: %s \"%s\" (based on prefered languages list %s)\n\n",
                       code, name,  airplay_video->lang);
                break;
            }
        }
        if (code) {
            break;
        }
        ptrc = strchr(ptrc,':');
        if(ptrc) {
            ptrc++;
            if (strlen(ptrc) < 2) {
                break;
            }
        }
    }

    if (!code) {
        code = languages[i_default].code;
        name = languages[i_default].name; 
        if (airplay_video->lang) {
            printf("no match with prefered language list %s\n", airplay_video->lang);
        }
        if (language_name) {
            printf("using HLS-specified language choice: %s \"%s\"\n\n", code, name); 
        } else {
            printf("using default language choice: %s \"%s\"\n\n", code, name);
        }
    } 

    /* update stored language code, name if changed */
    if (name != language_name) {   /* compare addresses */
        size_t len = strlen(name);
        char *new_language_name = (char *) calloc(len + 1, sizeof(char));
        char *new_language_code = (char *) calloc(len + 1, sizeof(char));
        if (!new_language_name || !new_language_code) {
            printf("Memory allocation failure (new_language_name/code\n");
            exit (1);
        }
        memcpy(new_language_name, name, len);
        set_language_name(airplay_video, new_language_name, len);
        len = strlen(code);
        memcpy(new_language_code, code, len);
        set_language_code(airplay_video, new_language_code, len);
    }
    
    int len = 0;
    for (int i = 0; i < slices; i++) {
        if (strlen(languages[i].code) == 0 || !strcmp(languages[i].code, code)) {
            len += languages[i].len;	
        }
    }
    char *new_master_playlist = (char *) calloc(len + 1, sizeof(char));

    char *ptr = new_master_playlist;
    for (int i = 0; i < slices; i++) {
        if (strlen(languages[i].code) == 0 || !strcmp(languages[i].code, code)) {
            strncpy(ptr, languages[i].start, languages[i].len);
            ptr += languages[i].len;
        }
    }

    for (int i = 1; i <= slices - 2 ; i++) {
        free (languages[i].name);
    }
    free (languages);
    free (master_playlist);
    
    return new_master_playlist;
}

/* returns a heap copy the caller must free -- see get_media_playlist for why */
char *get_master_playlist(airplay_video_t *airplay_video) {
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    char *copy = NULL;
    if (airplay_video->master_playlist) {
        size_t len = strlen(airplay_video->master_playlist);
        copy = (char *) malloc(len + 1);
        if (!copy) {
            printf("Memory allocation failure (get_master_playlist copy)\n");
            exit(1);
        }
        memcpy(copy, airplay_video->master_playlist, len + 1);
    }
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
    return copy;
}

/* media_data_store */

int get_num_media_uri(airplay_video_t *airplay_video) {
    return airplay_video->num_uri;
}

void destroy_media_data_store(airplay_video_t *airplay_video) {
    media_item_t *media_data_store = airplay_video->media_data_store; 
    if (media_data_store) {
        for (int i = 0; i < airplay_video->num_uri ; i ++ ) {
            if (media_data_store[i].uri) {
                free (media_data_store[i].uri);
            }
            if (media_data_store[i].playlist) {
                free (media_data_store[i].playlist);
            }
        }
    }
    free (media_data_store);
    airplay_video->num_uri = 0;
}

void create_media_data_store(airplay_video_t * airplay_video, char ** uri_list, int num_uri) {
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    destroy_media_data_store(airplay_video);
    media_item_t *media_data_store = calloc(num_uri, sizeof(media_item_t));
    if (!media_data_store) {
        printf("Memory allocation failure (media_data_store)\n");
        exit(1);
    }
    for (int i = 0; i < num_uri; i++) {
        media_data_store[i].uri = uri_list[i];
        media_data_store[i].playlist = NULL;
        media_data_store[i].num = i;
        media_data_store[i].count = 0;
        media_data_store[i].duration = 0;
        media_data_store[i].endlist = false;
        media_data_store[i].playlist_type = NONE;
        media_data_store[i].hls_version = 0;
        media_data_store[i].media_sequence = 0;
        media_data_store[i].fetch_pending = false; /* calloc already zeroes this; explicit for clarity */
        media_data_store[i].last_fetched = 0;
    }
    airplay_video->media_data_store = media_data_store;
    airplay_video->num_uri = num_uri;
    airplay_video->initial_fetch_complete = false;
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
}

void set_initial_fetch_complete(airplay_video_t *airplay_video) {
    airplay_video->initial_fetch_complete = true;
}

bool get_initial_fetch_complete(airplay_video_t *airplay_video) {
    return airplay_video->initial_fetch_complete;
}


static int parse_media_playlist(media_item_t *media_item) {
    const char *ptr = media_item->playlist;
    char extm3u[] = "#EXTM3U";
    char extinf[] = "#EXTINF:";
    char extx[] = "#EXT-X-";
    char playlist_type[] = "PLAYLIST-TYPE:";
    char version[] = "VERSION:";
    char media_sequence[] = "MEDIA-SEQUENCE:";
    ptr = strstr(ptr, extm3u);
    if (!ptr) {
        return -1;
    }
    ptr++;
    while (ptr) {
        const char *ptr1 = NULL;
        ptr = strstr(ptr, "#EXT");
        if (!ptr || !memcmp(ptr, extinf, strlen(extinf))) {
            break;
        }
        ptr = strstr(ptr, extx);
        if (!ptr) {
            break;
        }
        if ((ptr1 = strstr(ptr, playlist_type))) {
            ptr1 += strlen(playlist_type);
            if (!memcmp(ptr1,"VOD", strlen("VOD"))) {
                media_item->playlist_type = VOD;
            } else if (!memcmp(ptr1,"EVENT", strlen("EVENT"))) {
                media_item->playlist_type = EVENT;
            }
            ptr1 = NULL;
        }
        if ((ptr1 = strstr(ptr, version))) {
            char *endptr = NULL;
            ptr1 += strlen(version);
            media_item->hls_version = (int) strtol(ptr1, &endptr, 10);
            ptr1 = NULL;
        }
        if ((ptr1 = strstr(ptr, media_sequence))) {
            char *endptr = NULL;
            ptr1 += strlen(media_sequence);
            media_item->media_sequence = (int) strtol(ptr1, &endptr, 10);
            ptr1 = NULL;
        }
        ptr += strlen(extx);
    }
    return 0;
}

int store_media_playlist(airplay_video_t *airplay_video, char * media_playlist, int *count, float *duration, bool *endlist, int num) {
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    media_item_t *media_data_store = airplay_video->media_data_store;
    if ( num < 0 ||  num >= airplay_video->num_uri) {
        pthread_mutex_unlock(&airplay_video->media_data_store_lock);
        return -1;
    } else if (media_data_store[num].playlist && !media_data_store[num].fetch_pending) {
        /* fetch_pending means http_handler_hls explicitly asked for a fresh copy of
           an already-fetched slot (a live-stream on-demand refetch) -- that's the one
           case an already-populated slot is expected to be overwritten. */
        pthread_mutex_unlock(&airplay_video->media_data_store_lock);
        return -2;
    }
    if (media_data_store[num].fetch_pending) {
        media_data_store[num].fetch_pending = false;
        if (media_data_store[num].playlist) {
            free(media_data_store[num].playlist);
            media_data_store[num].playlist = NULL;
        }
    } else {
        /* dont store duplicate media paylists (only meaningful for the initial,
           sequential fetch-everything-before-play pass; an on-demand refetch above
           always overwrites its own slot directly) */
        for (int i = 0; i < num ; i++) {
            if (strcmp(media_data_store[i].uri, media_data_store[num].uri) == 0) {
                if (strcmp(media_data_store[i].playlist, media_playlist) == 0) {
                    media_data_store[num].num = i;
                    free (media_playlist);
                    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
                    return 1;
                }
                /* same URI but different content: expected for live streams, whose
                   media playlist keeps changing (new segments appended/old ones
                   dropped) -- unlike VOD, it's not actually a duplicate. Store this
                   slot's fresh content instead of aliasing it to the stale one. */
                break;
            }
        }
    }
    media_item_t *media_item = &media_data_store[num];
    media_item->playlist = media_playlist;
    media_item->count = *count;
    media_item->duration = *duration;
    media_item->endlist = *endlist;
    media_item->last_fetched = time(NULL);
    parse_media_playlist(media_item);
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
    return 0;
}

/* returns a heap copy the caller must free -- not the internal pointer, which a
   concurrent live-playlist refresh (create_media_data_store) can free out from
   under a caller still using it.

   should_fetch is set to true either when uri matches a known (already-allocated)
   slot that has no content yet, OR when it has content but is a live playlist (no
   #EXT-X-ENDLIST) that hasn't been refreshed in a while -- ExoPlayer (and any real
   HLS player) expects a live playlist's content to keep changing, and eventually
   calls it "stuck" if the same copy is served forever. A VOD playlist (endlist set)
   is exempt: it's correct for that content to never change. Either way this signals
   the caller (http_handler_hls) that it's worth firing an on-demand fcup_request for
   this URI. Left false if uri doesn't match any known slot, or a fetch for it is
   already pending. When *should_fetch is true, *remote_uri is set to the slot's full
   remote URI (owned by media_data_store, valid only until the next
   create_media_data_store -- caller must use it, e.g. to call fcup_request, before
   returning from this request). */
char * get_media_playlist(airplay_video_t *airplay_video, int *count, float *duration, const char *uri, bool *should_fetch, const char **remote_uri) {
    *should_fetch = false;
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    media_item_t *media_data_store = airplay_video->media_data_store;
    if (media_data_store == NULL) {
        pthread_mutex_unlock(&airplay_video->media_data_store_lock);
        return NULL;
    }
    for (int i = 0; i < airplay_video->num_uri; i++) {
        if (strstr(media_data_store[i].uri, uri)) {
            media_item_t *item = &media_data_store[media_data_store[i].num];
            const char *playlist = item->playlist;
            char *copy = NULL;
            if (playlist) {
                *count = item->count;
                *duration = item->duration;
                size_t len = strlen(playlist);
                copy = (char *) malloc(len + 1);
                if (!copy) {
                    printf("Memory allocation failure (get_media_playlist copy)\n");
                    exit(1);
                }
                memcpy(copy, playlist, len + 1);
                if (!item->endlist && !item->fetch_pending &&
                    time(NULL) - item->last_fetched >= MEDIA_PLAYLIST_REFRESH_SECS) {
                    item->fetch_pending = true;
                    *should_fetch = true;
                    *remote_uri = item->uri;
                }
            } else if (!item->fetch_pending) {
                item->fetch_pending = true;
                *should_fetch = true;
                *remote_uri = item->uri;
            }
            pthread_mutex_unlock(&airplay_video->media_data_store_lock);
            return copy;
        }
    }
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
    return NULL;
}

char * get_media_uri_by_num(airplay_video_t *airplay_video, int num) {
    media_item_t * media_data_store = airplay_video->media_data_store;
    if (num >= 0 && num < airplay_video->num_uri) {
        return  media_data_store[num].uri;
    }
    return NULL;
}

/* Finds which slot a FCUP response belongs to by matching the URL that was actually
   fetched, rather than assuming strict FIFO order. The initial sequential fetch (one
   URI at a time, in order, before on_video_play) happens to always get this right by
   position too, but an on-demand refetch (triggered by http_handler_hls after
   on_video_play, for a live stream) can complete out of that order entirely -- so
   http_handler_action uses this instead of trusting get_next_media_uri_id() blindly. */
int get_media_uri_index_by_remote_url(airplay_video_t *airplay_video, const char *remote_url) {
    pthread_mutex_lock(&airplay_video->media_data_store_lock);
    media_item_t *media_data_store = airplay_video->media_data_store;
    int found = -1;
    if (media_data_store) {
        for (int i = 0; i < airplay_video->num_uri; i++) {
            if (media_data_store[i].uri && strcmp(media_data_store[i].uri, remote_url) == 0) {
                found = i;
                break;
            }
        }
    }
    pthread_mutex_unlock(&airplay_video->media_data_store_lock);
    return found;
}

int analyze_media_playlist(char *playlist, float *duration, bool *endlist) {
    float next;
    int count = 0;
    char *ptr = strstr(playlist, "#EXTINF:");
    *duration = 0.0f;
    *endlist = false;
    char *end = NULL;
    while (ptr != NULL) {
        ptr += strlen("#EXTINF:");
        next = strtof(ptr, &end);
        *duration += next;
        count++;
        ptr = strstr(end, "#EXTINF:");
    }
    if (end) {
        *endlist = (strstr(end, "#EXT-X-ENDLIST"));
    }
    return count;
}

/* parse Master Playlist, make table of Media Playlist uri's that it lists */
int create_media_uri_table(const char *url_prefix, const char *master_playlist_data,
                           int datalen, char ***media_uri_table, int *num_uri) {
    const char *ptr = strstr(master_playlist_data, url_prefix);
    char ** table = NULL;
    if (ptr == NULL) {
        return -1;
    }
    int count = 0;
    while (ptr != NULL) {
        const char *end = strstr(ptr, "m3u8");
        if (end == NULL) {
            return 1;
        }
        end += sizeof("m3u8");
        count++;
        ptr = strstr(end, url_prefix);
    }
    table  = (char **)  calloc(count, sizeof(char *));
    if (!table) {
      return -1;
    }
    for (int i = 0; i < count; i++) {
        table[i] = NULL;
    }
    ptr = strstr(master_playlist_data, url_prefix);
    count = 0;
    while (ptr != NULL) {
        const char *end = strstr(ptr, "m3u8");
        char *uri;
        if (end == NULL) {
            return 0;
        }
        end += sizeof("m3u8");
        size_t len = end - ptr - 1;
	    uri  = (char *) calloc(len + 1, sizeof(char));
        if (!uri) {
            printf("Memory allocation failure (uri)\n");
            exit(1);
        }
	    memcpy(uri , ptr, len);
        table[count] = uri;
        uri =  NULL;	
	    count ++;
	    ptr = strstr(end, url_prefix);
    }
    *num_uri = count;

    *media_uri_table = table;
    return 0;
}

/* Adjust uri prefixes in the Master Playlist, for sending to the Media Player */
char *adjust_master_playlist (char *fcup_response_data, int fcup_response_datalen,
                              const char *uri_prefix, char *uri_local_prefix) {
    size_t uri_prefix_len = strlen(uri_prefix);
    size_t uri_local_prefix_len = strlen(uri_local_prefix);
    int counter = 0;
    char *ptr = strstr(fcup_response_data, uri_prefix);
    while (ptr != NULL) {
        counter++;
        ptr++;
        ptr = strstr(ptr, uri_prefix);
    }

    size_t len = uri_local_prefix_len - uri_prefix_len;
    len *= counter;
    len += fcup_response_datalen;
    int byte_count = 0;
    int new_len = (int) len;
    char *new_master = (char *) malloc(new_len + 1);
    if (!new_master) {
        printf("Memory allocation failure (new_master)\n");
        exit(1);
    }
    new_master[new_len] = '\0';
    char *first = fcup_response_data;
    char *new = new_master;
    char *last = strstr(first, uri_prefix);
    counter  = 0;
    while (last != NULL) {
        counter++;
        len = last - first;
        memcpy(new, first, len);
        byte_count += len;
        first = last + uri_prefix_len;
        new += len;
        memcpy(new, uri_local_prefix, uri_local_prefix_len);
        byte_count += uri_local_prefix_len;
        new += uri_local_prefix_len;
        last = strstr(last + uri_prefix_len, uri_prefix);
        if (last  == NULL) {
            len = fcup_response_data  + fcup_response_datalen  - first;
            memcpy(new, first, len);
            byte_count += len;
            break;
        }
    }
    assert(byte_count == new_len); 
    return new_master;
}

/* returns an independent, null-terminated heap copy of s (caller must free) */
static char *_raw_copy_playlist(const char *s) {
    size_t len = strlen(s);
    char *copy = (char *) malloc(len + 1);
    if (!copy) {
        printf("Memory allocation failure (playlist_copy)\n");
        exit(1);
    }
    memcpy(copy, s, len);
    copy[len] = '\0';
    return copy;
}

char *adjust_yt_condensed_playlist(const char *media_playlist) {
/* this copies a Media Playlist into a null-terminated string.
   If it has the "#YT-EXT-CONDENSED-URI" header, it is also expanded into
   the full Media Playlist format.
   It  returns a pointer to the expanded playlist, WHICH MUST BE FREED AFTER USE */

    const char *base_uri_begin;
    const char *params_begin;
    const char *prefix_begin;
    size_t base_uri_len;
    size_t params_len;
    size_t prefix_len;
    const char* ptr = strstr(media_playlist, "#EXTM3U\n");
    if (!ptr) return _raw_copy_playlist(media_playlist);

    ptr += strlen("#EXTM3U\n");
    if (strncmp(ptr, "#YT-EXT-CONDENSED-URL", strlen("#YT-EXT-CONDENSED-URL"))) {
        return _raw_copy_playlist(media_playlist);
    }
    /* condensed format assumed by everything below (BASE-URI/PARAMS/PREFIX all
       present) is only known to hold for YouTube's VOD playlists; live streams
       or other variants may omit fields, so bail out to a raw copy instead of
       crashing on the resulting NULL pointer arithmetic. */
    ptr = strstr(ptr, "BASE-URI=");
    if (!ptr) return _raw_copy_playlist(media_playlist);
    base_uri_begin = strchr(ptr, '"');
    if (!base_uri_begin) return _raw_copy_playlist(media_playlist);
    base_uri_begin++;
    ptr = strchr(base_uri_begin, '"');
    if (!ptr) return _raw_copy_playlist(media_playlist);
    base_uri_len = ptr - base_uri_begin;
    char *base_uri = (char *) calloc(base_uri_len + 1, sizeof(char));
    assert(base_uri);
    memcpy(base_uri, base_uri_begin, base_uri_len);  //must free

    ptr = strstr(ptr, "PARAMS=");
    if (!ptr) { free(base_uri); return _raw_copy_playlist(media_playlist); }
    params_begin = strchr(ptr, '"');
    if (!params_begin) { free(base_uri); return _raw_copy_playlist(media_playlist); }
    params_begin++;
    ptr = strchr(params_begin,'"');
    if (!ptr) { free(base_uri); return _raw_copy_playlist(media_playlist); }
    params_len = ptr - params_begin;
    char *params = (char *) calloc(params_len + 1, sizeof(char));
    assert(params);
    memcpy(params, params_begin, params_len);  //must free

    ptr = strstr(ptr, "PREFIX=");
    if (!ptr) { free(base_uri); free(params); return _raw_copy_playlist(media_playlist); }
    prefix_begin = strchr(ptr, '"');
    if (!prefix_begin) { free(base_uri); free(params); return _raw_copy_playlist(media_playlist); }
    prefix_begin++;
    ptr = strchr(prefix_begin,'"');
    if (!ptr) { free(base_uri); free(params); return _raw_copy_playlist(media_playlist); }
    prefix_len = ptr - prefix_begin;
    char *prefix = (char *) calloc(prefix_len + 1, sizeof(char));
    assert(prefix);
    memcpy(prefix, prefix_begin, prefix_len);  //must free

    /* expand params */
    int nparams = 0;
    int *params_size = NULL;
    const char **params_start = NULL;
    if (strlen(params)) {
        nparams = 1;
        const char * comma = strchr(params, ',');
        while (comma) {
            nparams++;
            comma++;
            comma = strchr(comma, ',');
        }
        params_start = (const char **) calloc(nparams, sizeof(char *));  //must free
        params_size = (int *)  calloc(nparams, sizeof(int));     //must free
        if (!params_start || !params_size) {
            printf("Memory allocation failure (params_start/size)\n");
            exit(1);
        }
        ptr = params;
        for (int i = 0; i < nparams; i++) {
            comma = strchr(ptr, ',');
            params_start[i] = ptr;
            if (comma) {
                params_size[i] = (int) (comma - ptr);
                ptr = comma;
                ptr++;
            } else {
                params_size[i] = (int) (params + params_len - ptr);
                break;
            }
        }
    }

    int count = 0;
    ptr = strstr(media_playlist, "#EXTINF");
    while (ptr) {
        count++;
        ptr = strstr(++ptr, "#EXTINF");
    }

    size_t old_size = strlen(media_playlist);
    /* Deliberately not attempting an exact/tight size estimate: this playlist text is
       small (a segment list, a few KB at most) and this buffer is short-lived, so a
       large flat over-allocation costs nothing meaningful. Two prior "tightened" margin
       attempts still underestimated real playlists and overflowed new_playlist below,
       so this pads by several multiples of the input rather than a per-chunk formula. */
    size_t new_len = (old_size + 4096) * 4 + (size_t) count * 4096;

    int byte_count = 0;
    char * new_playlist = (char *) malloc(new_len + 1);
    if (!new_playlist) {
        printf("Memory allocation failure (new_playlist)\n");
        exit(1);
    }
    new_playlist[new_len] = '\0';
    const char *old_pos = media_playlist;
    char *new_pos = new_playlist;
    ptr = old_pos;
    ptr = strstr(old_pos, "#EXTINF:");
    /* ptr itself must stay NULL if not found, so the while(ptr) loop below
       correctly terminates -- only the length computation needs a safe fallback. */
    size_t len = (ptr ? ptr : old_pos + strlen(old_pos)) - old_pos;
    /* copy header section before chunks */
    memcpy(new_pos, old_pos, len);
    byte_count += len;
    old_pos += len;
    new_pos += len;
    while (ptr) {
        /* for each chunk */
        const char *end = NULL;
        const char *start = strstr(ptr, prefix);
        if (!start) break; /* malformed/unexpected chunk shape: stop, let tail-copy pick up the rest */
        len = start - ptr;
        /* copy first line of chunk entry */
        memcpy(new_pos, old_pos, len);
        byte_count += len;
        old_pos += len;
        new_pos += len;
	
	    /* copy base uri  to replace prefix*/
        memcpy(new_pos, base_uri, base_uri_len);
        byte_count += base_uri_len;
        new_pos += base_uri_len;
        old_pos += prefix_len;
        ptr = strstr(old_pos, "#EXTINF:");

        /* insert the PARAMS separators on the slices line  */
        end = old_pos;
        int last = nparams - 1;
        for (int i = 0; i < nparams; i++) {
            if (i != last) {
                end = strchr(end, '/');
            } else {
                /* the next line starts with either #EXTINF (usually)
                or #EXT-X-ENDLIST (at last chunk)*/
	            end = strstr(end, "#EXT");
            }
            if (!end) {
                if (i == last) {
                    /* live streams (no #EXT-X-ENDLIST) or otherwise-unexpected shapes
                       can leave the last chunk with no following "#EXT" marker --
                       treat the rest of the string as this (final) chunk's content. */
                    end = old_pos + strlen(old_pos);
                } else {
                    /* no '/' separator found for a non-final param: can't safely
                       locate where this param's slice ends without one. Bailing out
                       here (rather than the old fallback of treating "rest of
                       string" as this slice) matters because that fallback advanced
                       old_pos to the end of the buffer and then one more byte past
                       it for the next iteration -- a real out-of-bounds pointer that
                       crashed on a later dereference. Stop rewriting chunks; the
                       tail-copy below carries the remainder through unmodified. */
                    goto stop_rewriting_chunks;
                }
            }
            *new_pos = '/';
            byte_count++;
            new_pos++;
            memcpy(new_pos, params_start[i], params_size[i]);
            byte_count += params_size[i];
            new_pos += params_size[i];
            *new_pos = '/';
            byte_count++;
            new_pos++;

            if (end < old_pos) {
                /* an unexpected tag (e.g. EXT-X-DISCONTINUITY/EXT-X-PROGRAM-DATE-TIME,
                   both legitimate in live playlists per RFC 8216, but not part of
                   this condensed-URI slice format the rest of this loop assumes)
                   matched "#EXT" or '/' earlier than expected. Using it anyway would
                   desync old_pos from ptr (the next #EXTINF the outer loop already
                   found) and each further chunk compounds that error until some
                   later iteration's pointer arithmetic goes out of bounds -- which is
                   exactly the crash this guards against. */
                goto stop_rewriting_chunks;
            }
            len = end - old_pos;
            end++;

            memcpy (new_pos, old_pos, len);
            byte_count += len;
            new_pos += len;
            old_pos += len;
            if (i != last) {
                old_pos++; /* last entry is not followed by "/" separator */
            }
        }
        if (ptr && old_pos != ptr) {
            /* old_pos (where the params rewriting for this chunk ended up) and ptr
               (the next #EXTINF, found independently before this loop ran) should
               always coincide -- if they don't, some assumption about this chunk's
               shape didn't hold (again, most likely an interleaved live-only tag).
               Bail out rather than let the mismatch compound across further chunks. */
            goto stop_rewriting_chunks;
        }
    }
 stop_rewriting_chunks:
    /* copy tail */

    len = media_playlist + strlen(media_playlist) - old_pos;
    memcpy(new_pos, old_pos, len);
    byte_count += len;
    new_pos += len;
    old_pos += len;

    /* new_len is a padded upper bound (see allocation above), not an exact size,
       so terminate at the real end rather than relying on the pre-set new_len byte. */
    new_playlist[byte_count] = '\0';
    assert(byte_count <= (int) new_len);

    free (prefix);
    free (base_uri);
    free (params);
    if (params_size) {
        free (params_size);
    }
    if (params_start) {
        free (params_start);
    }  

    return new_playlist;
}
